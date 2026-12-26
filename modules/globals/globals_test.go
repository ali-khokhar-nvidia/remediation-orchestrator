// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package globals

import (
	"errors"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestGlobalsBelongToTheRun(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		run := scriptrt.WithRun(ctx, scriptrt.Run{})
		if _, err := setGlobal(run, "key", starlark.String("value")); err != nil {
			return err
		}
		if got, err := getGlobal(run, "key"); got != starlark.String("value") || err != nil {
			t.Errorf("get = %v, %v, want value", got, err)
		}
		if err := unsetGlobal(run, "key"); err != nil {
			return err
		}
		if got, err := getGlobal(run, "key"); got != starlark.String("") || err != nil {
			t.Errorf("get after unset = %v, %v, want an empty string", got, err)
		}

		// ctx has no run, so a script must not think that the key is only unset.
		_, getErr := getGlobal(ctx, "key")
		_, setErr := setGlobal(ctx, "key", starlark.String("value"))
		for _, err := range []error{getErr, setErr, unsetGlobal(ctx, "key")} {
			if !errors.Is(err, scriptrt.ErrNoRun) {
				t.Errorf("err = %v, want ErrNoRun", err)
			}
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
