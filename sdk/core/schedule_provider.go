// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// ScheduleProvider is implemented by modules that declare Temporal schedules.
// Modules return schedule options as pure data; the moduleloader creates them post-construction.
//
// taskQueue is passed in by the moduleloader rather than being set by modules directly.
// Modules know the shape of their workload but not what task queues exist or how they're
// configured. The moduleloader owns that infrastructure concern and resolves it on behalf
// of the module.
//
// If task queues diverge in the future (e.g. heavy-compute vs fast-scheduling queues),
// this could evolve so that modules express workload intent and the moduleloader resolves
// that intent to a concrete queue.
type ScheduleProvider interface {
	ScheduleSpecs(taskQueue string) []client.ScheduleOptions
}

// EntrypointScheduleProvider describes one tenant schedule per active script
// entrypoint of the requested type. The module supplies stable logical IDs and
// a named workflow action. The reconciler owns all store and Temporal I/O.
type EntrypointScheduleProvider interface {
	ScheduleEntrypointType() scriptrt.EntrypointType
	ScheduleForEntrypoint(taskQueue string, ep *scriptrt.Entrypoint) (workflowexec.TenantScheduleRequest, error)
}

// EntrypointSyncResult contains the outcome of syncing entrypoint schedules.
type EntrypointSyncResult struct {
	ScheduleIDs []string
	Errors      []string
}
