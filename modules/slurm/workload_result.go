// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"encoding/json"
	"strconv"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const (
	workloadBusy    = "BUSY"
	workloadClear   = "CLEAR"
	workloadUnknown = "UNKNOWN"

	workloadNeedsSystemdScope = "needs_systemd_scope"
)

// NodeWorkload is a snapshot, not a lock against new allocations.
type NodeWorkload struct {
	Status    string             `json:"status"`
	Scheduler *SchedulerWorkload `json:"scheduler"`
	Local     *LocalWorkload     `json:"local"`
}

func (r *NodeWorkload) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":    scriptrt.MakeStarValue("BUSY if either source found work, CLEAR if both found none, UNKNOWN otherwise.", r.Status),
		"scheduler": scriptrt.MakeStarValue("Live scheduler evidence.", r.Scheduler),
		"local":     scriptrt.MakeStarValue("Compute-node evidence.", r.Local),
	}
}

// SchedulerWorkload retains only the verified target. Missing allocation
// fields must remain distinguishable from explicit zero values.
type SchedulerWorkload struct {
	Status        string         `json:"status"`
	Reason        string         `json:"reason"`
	NodeStates    []string       `json:"node_states"`
	AllocCPUs     *uint16        `json:"alloc_cpus"`
	AllocMemory   *uint64        `json:"alloc_memory"`
	TRESUsed      *string        `json:"tres_used"`
	NodeTruncated bool           `json:"node_truncated,omitempty"`
	Jobs          []*WorkloadJob `json:"jobs"`
	OmittedJobs   int            `json:"omitted_jobs"`
	Tracking      string         `json:"tracking"`
}

func (r *SchedulerWorkload) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":       scriptrt.MakeStarValue("Scheduler finding: BUSY, CLEAR or UNKNOWN.", r.Status),
		"reason":       scriptrt.MakeStarValue("Reason for the finding, or an empty string for a complete negative.", r.Reason),
		"node_states":  scriptrt.MakeStarValue("Target node state and flags.", r.NodeStates),
		"alloc_cpus":   scriptrt.MakeStarValue("Allocated CPUs, or None if unavailable.", r.AllocCPUs),
		"alloc_memory": scriptrt.MakeStarValue("Allocated memory in MB, or None if unavailable.", r.AllocMemory),
		"tres_used":    scriptrt.MakeStarValue("Allocated trackable resources, or None if unavailable.", r.TRESUsed),
		"jobs":         scriptrt.MakeStarValue("Target jobs, including retained finished records. Deciding evidence comes first.", r.Jobs),
		"truncated":    scriptrt.MakeStarValue("Whether size limits omitted node or job details.", r.NodeTruncated || r.OmittedJobs != 0),
		"omitted_jobs": scriptrt.MakeStarValue("Number of observed jobs omitted from jobs.", r.OmittedJobs),
	}
}

// WorkloadJob preserves the full state list because a flag can mask the base state in text output.
type WorkloadJob struct {
	JobID  uint32   `json:"job_id"`
	States []string `json:"states"`
}

func (r *WorkloadJob) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"job_id": scriptrt.MakeStarValue("Slurm job ID.", r.JobID),
		"states": scriptrt.MakeStarValue("Job base state and flags, including any COMPLETING flag.", r.States),
	}
}

// LocalWorkload distinguishes an observed empty scope from an unsuccessful scan.
type LocalWorkload struct {
	Status             string          `json:"status"`
	Reason             string          `json:"reason"`
	Empty              bool            `json:"empty"`
	Steps              []*WorkloadStep `json:"steps"`
	OmittedSteps       int             `json:"omitted_steps"`
	ActiveSystemdScope bool            `json:"active_systemd_scope,omitempty"`
}

func (r *LocalWorkload) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":        scriptrt.MakeStarValue("Compute-node finding: BUSY, CLEAR or UNKNOWN.", r.Status),
		"reason":        scriptrt.MakeStarValue("Reason for the finding. extern_only cannot distinguish a helper from an adopted session.", r.Reason),
		"empty":         scriptrt.MakeStarValue("A complete scan found no populated user subtrees. This can be true even when process tracking is unverified.", r.Empty),
		"steps":         scriptrt.MakeStarValue("Observed steps, with populated user subtrees first.", r.Steps),
		"truncated":     scriptrt.MakeStarValue("Whether the result size limit omitted step details.", r.OmittedSteps != 0),
		"omitted_steps": scriptrt.MakeStarValue("Number of observed steps omitted from steps.", r.OmittedSteps),
	}
}

// WorkloadStep identifies a Slurm step without exposing individual processes.
type WorkloadStep struct {
	JobID     uint32 `json:"job_id"`
	Step      string `json:"step"`
	Populated bool   `json:"populated"`
}

func (r *WorkloadStep) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"job_id":    scriptrt.MakeStarValue("Slurm job ID.", r.JobID),
		"step":      scriptrt.MakeStarValue("Step label, including the heterogeneous component suffix when present.", r.Step),
		"populated": scriptrt.MakeStarValue("Whether the step user subtree contained live processes.", r.Populated),
	}
}

func summarizeWorkload(scheduler *SchedulerWorkload, scan *LocalWorkload) *NodeWorkload {
	local := *scan
	// A persistent empty scope can exist even when the process tracker does
	// not put job processes there. Verify tracking only for a negative.
	if local.Empty {
		switch {
		case scheduler.Tracking == "verified" || (scheduler.Tracking == workloadNeedsSystemdScope && local.ActiveSystemdScope):
			local.Status, local.Reason = workloadClear, ""
		case scheduler.Tracking == workloadNeedsSystemdScope:
			local.Status, local.Reason = workloadUnknown, "scope_unverified"
		case scheduler.Tracking == "":
			local.Status, local.Reason = workloadUnknown, "config_not_checked"
		default:
			local.Status, local.Reason = workloadUnknown, scheduler.Tracking
		}
	}
	status := workloadUnknown
	if scheduler.Status == workloadBusy || local.Status == workloadBusy {
		status = workloadBusy
	} else if scheduler.Status == workloadClear && local.Status == workloadClear {
		status = workloadClear
	}
	return &NodeWorkload{Status: status, Scheduler: scheduler, Local: &local}
}

const workloadResultBytes = 512 << 10

const (
	workloadDeciding = iota
	workloadCleanup
	workloadAmbiguous
	workloadInactive
	workloadPriorities
)

type workloadDetail[T any] struct {
	value T
	size  int
}

// Keep a bounded prefix per priority while streaming. An active job at the
// end of a long list must still displace history at the beginning.
type workloadDetails[T interface{ *WorkloadJob | *WorkloadStep }] struct {
	count  int
	groups [workloadPriorities]struct {
		bytes   int
		entries []workloadDetail[T]
	}
}

func (d *workloadDetails[T]) add(value T, priority int) {
	d.count++
	group := &d.groups[priority]
	encoded, err := json.Marshal(value)
	if err != nil || group.bytes+len(encoded) > workloadResultBytes {
		return
	}
	group.bytes += len(encoded) + 1
	group.entries = append(group.entries, workloadDetail[T]{value, len(encoded)})
}

// Temporal's JSON converter includes escaped strings, array separators and
// the omission count. Size the envelope once, then account for each change.
func (d *workloadDetails[T]) finish(result any, values *[]T, omitted *int) {
	*values, *omitted = []T{}, 0
	envelope, err := json.Marshal(result)
	*omitted = d.count
	if err != nil {
		return
	}
	size := len(envelope) - 1 // exclude the initial zero in the omission count
	for _, group := range d.groups {
		for _, entry := range group.entries {
			next := size + entry.size
			if len(*values) > 0 {
				next++
			}
			if next+len(strconv.Itoa(*omitted-1)) > workloadResultBytes {
				continue
			}
			*values = append(*values, entry.value)
			*omitted--
			size = next
		}
	}
}
