// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestRunOf(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		run, other := WithRun(ctx, Run{ClusterID: "c"}), WithRun(ctx, Run{ClusterID: "other"})
		child, cancel := workflow.WithCancel(run)
		defer cancel()
		for want, ctx := range map[string]workflow.Context{"": ctx, "c": child, "other": other} {
			if got := RunOf(ctx); got != (Run{ClusterID: want}) {
				t.Errorf("run = %+v, want cluster %q", got, want)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
