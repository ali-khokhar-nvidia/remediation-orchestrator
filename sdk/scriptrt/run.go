// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"
)

// Run says what a run of a script is for.
type Run struct {
	ClusterID    string
	DatacenterID string

	// The script version and the workflow function, empty outside a script workflow, such as in the REPL or an agent.
	ScriptID   uuid.UUID
	ScriptName string
	Workflow   string
}

// RunOf returns the run that ctx belongs to. It is empty outside a run.
func RunOf(ctx workflow.Context) Run {
	if ctx == nil { // from AllowOutsideWorkflow
		return Run{}
	}
	storage, ok := GetThreadLocalStorageFromContext(ctx)
	if !ok {
		return Run{}
	}
	run := Run{ClusterID: storage.ClusterID, DatacenterID: storage.DatacenterID}
	if running, ok := storage.RunningWorkflow(); ok {
		run.ScriptID, run.ScriptName, run.Workflow = running.ScriptID, running.ScriptName, running.Workflow
	}
	return run
}
