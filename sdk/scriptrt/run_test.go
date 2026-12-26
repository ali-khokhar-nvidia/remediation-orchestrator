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
	if got := RunOf(nil); got != (Run{}) {
		t.Errorf("without a context: %+v, want no run", got)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if got := RunOf(ctx); got != (Run{}) {
			t.Errorf("outside a run: %+v, want no run", got)
		}
		ctx = WithThreadLocalStorageInContext(ctx, &ThreadLocalStorage{ClusterID: "c"})
		if got := RunOf(ctx).ClusterID; got != "c" {
			t.Errorf("cluster ID of the run: %q, want c", got)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
