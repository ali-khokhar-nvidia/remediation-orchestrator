// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"testing"
	"time"

	nexusrpc "github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/workflow"
)

func TestCallTimeoutOptions(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		total, start, wantStart int
	}{
		{"independent budgets", 600, 60, 60},
		{"start capped by total", 30, 60, 30},
		{"equal budgets", 45, 45, 45},
		{"total only", 60, 0, 0},
		{"start only", 0, 60, 60},
		{"server defaults", 0, 0, 0},
		{"maximum total", 9223372036, 0, 0},
		{"maximum start", 0, 9223372036, 9223372036},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newEnv(t)
			args := validArgs()
			args.TimeoutSeconds = tc.total
			args.StartTimeoutSeconds = tc.start
			options := workflow.NexusOperationOptions{CancellationType: workflow.NexusOperationCancellationTypeWaitCompleted, ScheduleToCloseTimeout: time.Duration(tc.total) * time.Second, ScheduleToStartTimeout: time.Duration(tc.wantStart) * time.Second}
			env.OnNexusOperation(testService, nexusrpc.NewOperationReference[map[string]any, map[string]any](testOperation), args.Args, options).Return(&nexusrpc.HandlerStartOperationResultSync[map[string]any]{Value: map[string]any{"ok": true}}, nil).Once()
			env.ExecuteWorkflow(callWorkflow, args, testTenantUUID)
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			env.AssertExpectations(t)
		})
	}
}
