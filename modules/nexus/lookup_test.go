// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
)

func TestLookupCanRecoverWithinRunWithoutCachingFailures(t *testing.T) {
	for _, first := range []string{"pending", "activity failure"} {
		t.Run(first, func(t *testing.T) {
			env := newEnv(t)
			m := *testModule

			svc := nexuslifecycle.Service{Endpoint: testEndpoint, Name: testService}
			calls := 0
			env.RegisterActivityWithOptions(func(_ context.Context, in nexusdiscovery.LookupRequest) (*lookupResult, error) {
				if in.Endpoint != svc.Endpoint || in.Service != svc.Name {
					return nil, fmt.Errorf("wrong lookup: %+v", in)
				}
				calls++
				if calls == 1 {
					if first == "activity failure" {
						return nil, temporal.NewNonRetryableApplicationError("cache unavailable", "test", nil)
					}
					return &lookupResult{Allowed: true}, nil
				}
				return &lookupResult{Allowed: true, LookupResult: nexusdiscovery.LookupResult{Ready: true, Description: nexusdiscovery.Description{ProtocolVersion: 1, Service: testService, Methods: []string{testOperation}}}}, nil
			}, activity.RegisterOptions{Name: "nexus/lookup"})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				allowed, err := m.lookupService(ctx, svc)
				if first == "activity failure" {
					if err == nil {
						return fmt.Errorf("failed lookup was cached: allowed=%t error=%v", allowed.Allowed, err)
					}
				} else {
					if err != nil || !allowed.Allowed {
						return fmt.Errorf("pending lookup rejected policy: %v", err)
					}
					if _, err = m.description(svc, allowed.LookupResult); err == nil || !strings.Contains(err.Error(), "never been successfully discovered") {
						return fmt.Errorf("expected pending discovery, got %v", err)
					}
				}
				for range 2 {
					allowed, err = m.lookupService(ctx, svc)
					if err != nil || !allowed.Allowed {
						return fmt.Errorf("recovered policy: allowed=%t error=%v", allowed.Allowed, err)
					}
					d, err := m.description(svc, allowed.LookupResult)
					if err != nil || d.OperationLabel(testOperation) != testOperation {
						return fmt.Errorf("recovered description=%+v error=%v", d, err)
					}
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if calls != 3 {
				t.Fatalf("lookup calls=%d, want one failure and two fresh successes", calls)
			}
		})
	}
}
