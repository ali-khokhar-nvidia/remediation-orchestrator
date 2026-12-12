// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"bufio"
	"compress/gzip"
	"context"
	"io"
	"regexp"
	"slices"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
)

func inspectScheduler(ctx context.Context, hostname string, run workloadCommand) *SchedulerWorkload {
	// Bare --json inherits site parser flags such as +complex, which
	// encodes empty tres_used as null instead of the expected "".
	jobs := workloadQueue{hostname: hostname}
	jobErr := run(ctx, workloadSlurmCommand("squeue --local --all --states=all --json=latest -w "+command.ShellQuote(hostname)),
		func(r io.Reader) error { return readWorkloadList(r, "jobs", jobs.observe) })

	// squeue -w accepts the first match by name OR hostname. A named
	// scontrol query would hide a second record sharing that hostname.
	// Compress the full inventory to keep the SSH transfer small.
	var target *workloadNode
	ambiguous := false
	nodeErr := run(ctx, workloadSlurmCommand("scontrol --all --json=latest show node | gzip -c"), func(r io.Reader) error {
		nodes, err := gzip.NewReader(r)
		if err != nil {
			return err
		}
		defer nodes.Close()
		return readWorkloadList(nodes, "nodes", func(node workloadNode) {
			switch {
			case node.Name == "" || node.Hostname == "":
				ambiguous = true
			case node.Name != hostname && node.Hostname != hostname:
				return
			case target != nil || node.Name != hostname || node.Hostname != hostname:
				ambiguous = true
			default:
				target = &node
			}
		})
	})
	if nodeErr != nil {
		return &SchedulerWorkload{Status: workloadUnknown, Reason: workloadFailure(nodeErr, "node_read_failed")}
	}
	if ambiguous || target == nil {
		return &SchedulerWorkload{Status: workloadUnknown, Reason: "node_identity_unverified"}
	}
	result := target.observation()
	if jobErr != nil {
		// A streamed job can precede a JSON error or a failed command exit.
		// Only the independent node read can establish scheduler work here.
		if result.Status != workloadBusy {
			result.Status, result.Reason = workloadUnknown, workloadFailure(jobErr, "queue_read_failed")
		}
		return result
	}
	switch {
	case result.Status == workloadBusy:
		// A positive allocation does not require a visible job.
	case jobs.active:
		result.Status, result.Reason = workloadBusy, "active_job"
	case result.Status != workloadClear:
		// Unavailability can cause Slurm to give up waiting for cleanup.
	case jobs.completing:
		// The job's cleanup list can lag this node's epilog, including
		// across a requeue. Keep both observations without guessing which.
		result.Status, result.Reason = workloadUnknown, "cleanup_conflict"
	case jobs.unverified:
		result.Status, result.Reason = workloadUnknown, "job_unverified"
	default:
		// show config also pings the controllers. Pay that cost only to
		// qualify a potential negative, independent of the compute scan.
		config := make(workloadConfig)
		err := run(ctx, workloadSlurmCommand("scontrol show config"), config.read)
		if err != nil {
			result.Status, result.Reason = workloadUnknown, workloadFailure(err, "config_read_failed")
			result.Tracking = result.Reason
		} else {
			result.Tracking = config.tracking()
			if reason := config.jobRestriction(); reason != "" {
				result.Status, result.Reason = workloadUnknown, reason
			}
		}
	}
	jobs.details.finish(result, &result.Jobs, &result.OmittedJobs)
	return result
}

func workloadSlurmCommand(cmd string) string {
	// Both clients inherit selection filters (including SCONTROL_FUTURE).
	// Preserve the host's configured Slurm installation and credentials.
	const clearFilters = `unset -v SLURM_CLUSTERS "${!SQUEUE_@}" "${!SCONTROL_@}" && `
	// A successful gzip must not mask a failed scontrol.
	return "bash -o pipefail -c " + command.ShellQuote(clearFilters+cmd)
}

type workloadQueue struct {
	hostname                       string
	active, completing, unverified bool
	details                        workloadDetails[*WorkloadJob]
}

type workloadJobRow struct {
	ID     uint32   `json:"job_id"`
	States []string `json:"job_state"`
	Nodes  string   `json:"nodes"`
}

func (q *workloadQueue) observe(row workloadJobRow) {
	// The client already filtered by target. A non-matching result is a
	// contradiction, not evidence that the queue was empty.
	if row.ID == 0 || !allocatedOnTarget(row.Nodes, q.hostname) {
		q.unverified = true
		return
	}
	priority := workloadAmbiguous
	base := ""
	bases := 0
	for _, state := range row.States {
		switch state {
		case "PENDING", "RUNNING", "SUSPENDED", "COMPLETED", "CANCELLED", "FAILED",
			"TIMEOUT", "NODE_FAIL", "PREEMPTED", "BOOT_FAIL", "DEADLINE", "OUT_OF_MEMORY":
			bases++
			base = state
		}
	}
	switch {
	case bases != 1:
		q.unverified = true
	case slices.Contains(row.States, "COMPLETING"):
		q.completing = true
		priority = workloadCleanup
	case base == "RUNNING" || base == "SUSPENDED" || slices.Contains(row.States, "CONFIGURING"):
		q.active = true
		priority = workloadDeciding
	case base != "PENDING" && len(row.States) == 1:
		// Slurm retains finished jobs with their original allocation. Only
		// an unflagged finished base is unambiguously historical.
		priority = workloadInactive
	default:
		// A late SIGSTOP reply can set STOPPED even after cancellation.
		q.unverified = true
	}
	q.details.add(&WorkloadJob{JobID: row.ID, States: row.States}, priority)
}

// EnumerateNodeList skips empty elements and trims whitespace. A truncated
// allocation must not qualify a retained job as verified history.
var incompleteAllocation = regexp.MustCompile(`(^|,|\[)(,|\]|$)|[^a-zA-Z0-9._,\[\]-]`)

func allocatedOnTarget(hostlist, hostname string) bool {
	if hostlist == hostname {
		return true
	}
	if !strings.ContainsAny(hostlist, "[,") || incompleteAllocation.MatchString(hostlist) {
		return false
	}
	nodes, err := slurmutil.EnumerateNodeList(hostlist)
	if err != nil {
		return false
	}
	count := 0
	for name := range nodes {
		count++
		if count > 65_536 {
			return false
		}
		if name == hostname {
			return true
		}
	}
	return false
}

type workloadNode struct {
	Name        string   `json:"name"`
	Hostname    string   `json:"hostname"`
	States      []string `json:"state"`
	AllocCPUs   *uint16  `json:"alloc_cpus"`
	AllocMemory *uint64  `json:"alloc_memory"`
	TRESUsed    *string  `json:"tres_used"`
}

func (n *workloadNode) observation() *SchedulerWorkload {
	r := &SchedulerWorkload{
		Status: workloadUnknown, Reason: "node_unverified",
		AllocCPUs: n.AllocCPUs, AllocMemory: n.AllocMemory,
	}
	// Bound the non-list metadata independently of the job budget. A
	// missing or oversized field cannot establish a negative.
	if len(n.States) <= 64 && !slices.ContainsFunc(n.States, func(s string) bool { return len(s) > 64 }) {
		r.NodeStates = n.States
	} else {
		r.NodeTruncated = true
	}
	if n.TRESUsed != nil && len(*n.TRESUsed) > 16_384 {
		r.NodeTruncated = true
	} else {
		r.TRESUsed = n.TRESUsed
	}
	idle, responsive := false, true
	for _, state := range n.States {
		switch state {
		case "ALLOCATED", "MIXED", "COMPLETING":
			r.Status, r.Reason = workloadBusy, "node_allocated_or_completing"
			return r
		case "IDLE":
			if idle {
				responsive = false
			}
			idle = true
		case "RESERVED", "MAINTENANCE", "BLOCKED", "DRAIN", "PLANNED", "DYNAMIC_NORM", "CLOUD":
			// Admission and provisioning flags do not imply work.
			// CLOUD can persist after power-up.
		default:
			responsive = false
		}
	}
	if n.AllocCPUs != nil && *n.AllocCPUs > 0 || n.AllocMemory != nil && *n.AllocMemory > 0 ||
		n.TRESUsed != nil && hasAllocatedTRES(*n.TRESUsed) {
		r.Status, r.Reason = workloadBusy, "allocated_resources"
	} else if idle && responsive && r.NodeStates != nil && r.AllocCPUs != nil && r.AllocMemory != nil && r.TRESUsed != nil && *r.TRESUsed == "" {
		r.Status, r.Reason = workloadClear, ""
	}
	return r
}

// A no-consume TRES can appear with a literal zero. A nonempty string by
// itself is neither proof of positive allocation nor a verified empty TRES.
var workloadTRES = regexp.MustCompile(`^[[:alnum:]_./:-]+=([0-9]+(?:\.[0-9]+)?)[KkMGTPE]?$`)

func hasAllocatedTRES(value string) bool {
	for pair := range strings.SplitSeq(value, ",") {
		if match := workloadTRES.FindStringSubmatch(pair); match != nil && strings.ContainsAny(match[1], "123456789") {
			return true
		}
	}
	return false
}

type workloadConfig map[string]string

func (c workloadConfig) read(r io.Reader) error {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		key, value, _ := strings.Cut(scanner.Text(), "=")
		key = strings.TrimSpace(key)
		switch key {
		case "PrivateData", "ProctrackType", "CgroupPlugin", "CgroupMountpoint", "CgroupSlice",
			"IgnoreSystemd", "IgnoreSystemdOnFailure":
			if _, duplicate := c[key]; duplicate {
				value = ""
			}
			c[key] = strings.TrimSpace(value)
		}
	}
	return scanner.Err()
}

func (c workloadConfig) jobRestriction() string {
	if c["PrivateData"] == "none" {
		return ""
	}
	seen := make(map[string]bool)
	for flag := range strings.SplitSeq(c["PrivateData"], ",") {
		switch flag {
		case "jobs":
			return "private_jobs"
		case "accounts", "events", "nodes", "partitions", "reservations", "usage", "users":
			if seen[flag] {
				return "visibility_unverified"
			}
			seen[flag] = true
		default:
			return "visibility_unverified"
		}
	}
	return ""
}

func (c workloadConfig) tracking() string {
	if c["ProctrackType"] != "proctrack/cgroup" || (c["CgroupPlugin"] != "cgroup/v2" && c["CgroupPlugin"] != "autodetect") {
		return "tracking_unverified"
	}
	if c["CgroupMountpoint"] != "/sys/fs/cgroup" {
		return "scope_unverified"
	}
	// An unset slice and a literal "(null)" look identical. Only accept
	// that value when Slurm cannot create the scope without systemd.
	if c["CgroupSlice"] == "system.slice" ||
		(c["CgroupSlice"] == "(null)" && c["IgnoreSystemd"] == "no" && c["IgnoreSystemdOnFailure"] == "no") {
		return workloadNeedsSystemdScope
	}
	return "scope_unverified"
}
