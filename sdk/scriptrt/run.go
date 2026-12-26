// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"errors"
	"fmt"
	"go/token"
	"reflect"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"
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

// scriptRun is a run and what modules keep for it.
type scriptRun struct {
	Run
	state map[reflect.Type]any // by the T of RunState
}

// WithRun starts a run of a script: ctx, and every context derived from it, belongs to the run. Inside a run
// it would start another one, without the state of the first, so only what runs a script calls it, once.
func WithRun(ctx workflow.Context, run Run) workflow.Context {
	return workflow.WithValue(ctx, runContextKey{}, &scriptRun{Run: run, state: make(map[reflect.Type]any)})
}

// sameRun reports whether a and b belong to the same workflow run, and to the same run of a script in it.
func sameRun(a, b workflow.Context) bool {
	return workflow.GetInfo(a).WorkflowExecution == workflow.GetInfo(b).WorkflowExecution &&
		a.Value(runContextKey{}) == b.Value(runContextKey{})
}

func runOf(ctx workflow.Context) *scriptRun {
	if ctx == nil { // from AllowOutsideWorkflow
		return nil
	}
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

// RunState returns the T that a module keeps for the run that ctx belongs to. The first call in a run
// creates it. Outside a run it returns ErrNoRun.
//
// T is a map type, or a pointer to a type, that the module declares and doesn't export. It is the key, so no
// other module can reach the state, and RunState panics for any other type. A module that is loaded under two
// names has one state for both. create must not wait for anything in the workflow.
func RunState[T any](ctx workflow.Context, create func() T) (T, error) {
	run := runOf(ctx)
	if run == nil {
		var none T
		return none, ErrNoRun
	}
	key := reflect.TypeFor[T]()
	state, ok := run.state[key].(T)
	if !ok {
		if !isStateType(key) {
			panic(fmt.Sprintf("RunState: %s is not a map type or a pointer to a type that the module declares and doesn't export", key))
		}
		state = create()
		run.state[key] = state
	}
	return state, nil
}

// isStateType reports whether t is a map or a pointer, whose changes stay in the run, and only the package
// that declares it can name it.
func isStateType(t reflect.Type) bool {
	if t.Kind() == reflect.Pointer && t.Name() == "" {
		t = t.Elem()
	} else if t.Kind() != reflect.Map {
		return false
	}
	return t.PkgPath() != "" && !token.IsExported(t.Name())
}
