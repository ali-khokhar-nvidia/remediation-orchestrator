// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"errors"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// ErrNoRun means that ctx does not belong to a run of a script.
var ErrNoRun = errors.New("only works in a script workflow, a REPL or an agent")

// Run says what a run of a script is for. Nothing changes it while the run goes on.
type Run struct {
	ClusterID    string
	DatacenterID string

	// The script version and the workflow function, empty outside a script workflow, such as in the REPL or an agent.
	ScriptID   uuid.UUID
	ScriptName string
	Workflow   string
}

type runContextKey struct{}

// scriptRun is a run and what its script keeps with the globals module.
type scriptRun struct {
	Run
	globals map[string]starlark.Value
}

// WithRun starts a run of a script: ctx, and every context derived from it, belongs to the run. Inside a run
// it would start another one, without the globals of the first, so only what runs a script calls it, once.
func WithRun(ctx workflow.Context, run Run) workflow.Context {
	return workflow.WithValue(ctx, runContextKey{}, &scriptRun{Run: run, globals: make(map[string]starlark.Value)})
}

func runOf(ctx workflow.Context) *scriptRun {
	run, _ := ctx.Value(runContextKey{}).(*scriptRun)
	return run
}

// RunOf returns the run that ctx belongs to. It is empty outside a run.
func RunOf(ctx workflow.Context) Run {
	if run := runOf(ctx); run != nil {
		return run.Run
	}
	return Run{}
}
