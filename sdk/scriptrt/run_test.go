// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"errors"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

type (
	countsOfRun map[string]int
	otherCounts map[string]int
)

func newCounts() countsOfRun { return countsOfRun{} }

func TestRunState(t *testing.T) {
	t.Parallel()
	// AllowOutsideWorkflow hands over a nil context while a script loads.
	if _, err := RunState(nil, newCounts); !errors.Is(err, ErrNoRun) || RunOf(nil) != (Run{}) {
		t.Errorf("without a context: %v, %+v, want ErrNoRun and no run", err, RunOf(nil))
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if _, err := RunState(ctx, newCounts); !errors.Is(err, ErrNoRun) || RunOf(ctx) != (Run{}) {
			t.Errorf("outside a run: %v, %+v, want ErrNoRun and no run", err, RunOf(ctx))
		}
		run, other := WithRun(ctx, Run{ClusterID: "c"}), WithRun(ctx, Run{ClusterID: "other"})
		child, cancel := workflow.WithCancel(run)
		defer cancel()
		counts, err := RunState(run, newCounts)
		if err != nil {
			return err
		}
		counts["a"]++
		if got, err := RunState(child, newCounts); err != nil || got["a"] != 1 || RunOf(child).ClusterID != "c" {
			t.Errorf("same run: %v, %v, %+v", got, err, RunOf(child))
		}
		if got, err := RunState(run, func() otherCounts { return otherCounts{} }); err != nil || len(got) != 0 {
			t.Errorf("another type: %v, %v, want empty", got, err)
		}
		if got, err := RunState(other, newCounts); err != nil || len(got) != 0 || RunOf(other).ClusterID != "other" {
			t.Errorf("another run: %v, %v, want empty", got, err)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

type (
	// ExportedCounts can be named by any package.
	ExportedCounts struct{}
	// ExportedPointer too, although it points to a type that can't.
	ExportedPointer *structOfRun
	structOfRun     struct{}
)

// Two modules that use the same type would share their state without noticing, and changes to a plain
// value would get lost.
func TestRunStateRefusesOtherTypes(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = WithRun(ctx, Run{})
		for name, use := range map[string]func(){
			"map":              func() { _, _ = RunState(ctx, func() map[string]string { return nil }) },
			"exported":         func() { _, _ = RunState(ctx, func() *ExportedCounts { return nil }) },
			"exported pointer": func() { _, _ = RunState(ctx, func() ExportedPointer { return nil }) },
			"plain value":      func() { _, _ = RunState(ctx, func() structOfRun { return structOfRun{} }) },
		} {
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("%s: want a panic", name)
					}
				}()
				use()
			}()
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
