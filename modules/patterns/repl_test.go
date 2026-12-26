// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// The REPL command that waits for a task shows what the task prints, whichever command made it.
func TestTaskPrintsInTheCommandThatWaits(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("patterns", New())))
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		repl := scriptrt.NewREPLSession(rt, nil, scriptrt.WithTemporalThreadModifier(ctx))
		if _, _, err := repl.Execute(`task = patterns.spawn(lambda _: print("from the task"))`); err != nil {
			return err
		}
		_, output, err := repl.Execute(`patterns.wait("task", task)`)
		if output != "from the task\n" {
			t.Errorf("output = %q, want what the task printed", output)
		}
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
