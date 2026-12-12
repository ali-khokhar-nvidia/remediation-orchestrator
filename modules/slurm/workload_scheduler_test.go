// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const (
	workloadTarget = "node01"
	idleNode       = `{"name":"node01","hostname":"node01","state":["IDLE"],"alloc_cpus":0,"alloc_memory":0,"tres_used":"","reason":"not for history"}`
	emptyJobs      = `{"jobs":[],"errors":[],"warnings":[{"description":"Zero jobs to dump"}]}`
	standardConfig = `Configuration data as of today
PrivateData             = none
ProctrackType           = proctrack/cgroup
CgroupPlugin            = autodetect
CgroupMountpoint        = /sys/fs/cgroup
CgroupSlice             = system.slice
Slurmctld(primary) is UP
`
)

func slurmList(name string, rows ...string) string {
	return fmt.Sprintf(`{"%s":[%s],"errors":[],"warnings":[]}`, name, strings.Join(rows, ","))
}

func jobRow(id int, states ...string) string {
	return fmt.Sprintf(`{"job_id":%d,"nodes":"node[01-03]","job_state":["%s"],"comment":"not for history"}`, id, strings.Join(states, `","`))
}

func nodeWithStates(states ...string) string {
	return strings.Replace(idleNode, `"IDLE"`, `"`+strings.Join(states, `","`)+`"`, 1)
}

type schedulerInput struct {
	jobs, nodes, config string
	failCommand         string
	commands            []string
}

func idleScheduler() *schedulerInput {
	return &schedulerInput{jobs: emptyJobs, nodes: slurmList("nodes", idleNode), config: standardConfig}
}

func (s *schedulerInput) inspect(t *testing.T, wantStatus string, wantConfig bool) *SchedulerWorkload {
	t.Helper()
	s.commands = nil
	want := []string{"squeue --local --all --states=all --json -w", "scontrol --all --json show node"}
	if wantConfig {
		want = append(want, "scontrol show config")
	}
	got := inspectScheduler(t.Context(), workloadTarget, func(_ context.Context, command string, read func(io.Reader) error) error {
		i := len(s.commands)
		s.commands = append(s.commands, command)
		if i >= len(want) || !strings.Contains(command, want[i]) || strings.Contains(command, "sudo") {
			t.Fatalf("unexpected command %q, want %v", command, want)
		}
		if err := read(strings.NewReader([]string{s.jobs, s.nodes, s.config}[i])); err != nil {
			return err
		}
		if s.failCommand != "" && strings.Contains(command, s.failCommand) {
			return errors.New("not for history")
		}
		return nil
	})
	if len(s.commands) != len(want) || got.Status != wantStatus || (wantStatus == "UNKNOWN" && got.Reason == "") {
		t.Fatalf("commands = %v, scheduler = %s (%s), want %v and %s", s.commands, got.Status, got.Reason, want, wantStatus)
	}
	return got
}

func TestInspectNodeWorkloadJobsAndAllocation(t *testing.T) {
	for _, states := range [][]string{{"RUNNING"}, {"SUSPENDED"}, {"PENDING", "CONFIGURING"}, {"RUNNING", "STOPPED"}} {
		s := idleScheduler()
		s.jobs = slurmList("jobs", jobRow(42, states...))
		got := s.inspect(t, "BUSY", false)
		if len(got.Jobs) != 1 || got.Jobs[0].JobID != 42 || !slices.Equal(got.Jobs[0].States, states) {
			t.Fatalf("missing active job %v: %+v", states, got)
		}
	}
	for _, states := range [][]string{
		{"MIXED"},
		{"ALLOCATED"},
		{"IDLE", "COMPLETING"},
		{"IDLE", "DYNAMIC_NORM", "COMPLETING"},
	} {
		s := idleScheduler()
		s.nodes = slurmList("nodes", nodeWithStates(states...))
		s.inspect(t, "BUSY", false)
	}
}

func TestInspectNodeWorkloadVisibility(t *testing.T) {
	for _, value := range []string{"none", "accounts,events,nodes,partitions,reservations,usage,users"} {
		s := idleScheduler()
		s.config = strings.Replace(standardConfig, "none", value, 1)
		s.inspect(t, "CLEAR", true)
	}
	for _, value := range []string{
		"jobs", "events,jobs,users", "accounts,events,jobs,nodes,partitions,reservations,usage,users",
		"all", "unknown", "none,users", "users,", "accounts,accounts", "none\nPrivateData = none", "", "none more",
	} {
		s := idleScheduler()
		s.config = strings.Replace(standardConfig, "none", value, 1)
		s.inspect(t, "UNKNOWN", true)
	}
	s := idleScheduler()
	s.config = ""
	s.inspect(t, "UNKNOWN", true)
	s.config, s.failCommand = standardConfig, "show config"
	s.inspect(t, "UNKNOWN", true)

	// Run the actual shell wrappers, with a narrowed environment and no Slurm installation.
	const prelude = `
export SQUEUE_USERS=someone SQUEUE_ACCOUNT=test SQUEUE_STATES=PENDING SQUEUE_NEW_FILTER=test SLURM_CLUSTERS=other SCONTROL_FUTURE=1
show_args() {
    [[ -z ${SQUEUE_USERS+x}${SQUEUE_ACCOUNT+x}${SQUEUE_STATES+x}${SQUEUE_NEW_FILTER+x}${SLURM_CLUSTERS+x}${SCONTROL_FUTURE+x} ]] || exit 3
    printf '%s\n' "$@"
}
squeue() { show_args squeue "$@"; }
scontrol() { show_args scontrol "$@"; }
export -f squeue scontrol show_args
`
	for i, want := range []string{"squeue --local --all --states=all --json -w node01", "scontrol --all --json show node", "scontrol show config"} {
		output, err := exec.CommandContext(t.Context(), "/bin/bash", "-c", prelude+s.commands[i]).CombinedOutput()
		if err != nil || strings.TrimSpace(string(output)) != strings.ReplaceAll(want, " ", "\n") {
			t.Fatalf("command %d: %q, %v, want %q", i, output, err, want)
		}
	}
}

func TestInspectNodeWorkloadVisibilityTiming(t *testing.T) {
	for _, command := range []string{"job", "allocation", "incomplete"} {
		s := idleScheduler()
		want := "BUSY"
		switch command {
		case "job":
			s.jobs = slurmList("jobs", jobRow(10, "RUNNING"))
		case "allocation":
			s.nodes = slurmList("nodes", nodeWithStates("ALLOCATED"))
		case "incomplete":
			s.jobs, want = "", "UNKNOWN"
		}
		got := summarizeWorkload(s.inspect(t, want, false), localResult(t, "v2\ndone\n"))
		if !got.Local.Empty || got.Local.Status != "UNKNOWN" || got.Local.Reason == "" {
			t.Fatalf("%s: qualified an empty scan without config: %+v", command, got.Local)
		}
	}
	for _, fail := range []bool{true, false} {
		s := idleScheduler()
		if fail {
			s.failCommand = "show config"
		} else {
			s.config = strings.Replace(standardConfig, "none", "jobs", 1)
		}
		got := summarizeWorkload(s.inspect(t, "UNKNOWN", true), localResult(t, "v2\n8 batch 1\ndone\n"))
		if got.Status != "BUSY" || got.Local.Status != "BUSY" {
			t.Fatal("job visibility erased independent local evidence")
		}
		got = summarizeWorkload(s.inspect(t, "UNKNOWN", true), localResult(t, "v2\ndone\n"))
		if got.Status != "UNKNOWN" || (got.Local.Status == "CLEAR") == fail {
			t.Fatalf("failed config = %t, got %+v", fail, got.Local)
		}
	}
}

func TestInspectNodeWorkloadNodeReadback(t *testing.T) {
	s := idleScheduler()
	s.nodes = slurmList("nodes", strings.Replace(idleNode, `"alloc_cpus":0,"alloc_memory":0,"tres_used":""`, `"alloc_cpus":3,"alloc_memory":4096,"tres_used":"gres/gpu=1"`, 1))
	s.jobs = slurmList("jobs", jobRow(1, "FAILED"))
	got := s.inspect(t, "BUSY", false)
	if got.AllocCPUs == nil || *got.AllocCPUs != 3 || got.AllocMemory == nil || *got.AllocMemory != 4096 || got.TRESUsed == nil || *got.TRESUsed != "gres/gpu=1" {
		t.Fatalf("missing direct allocation: %+v", got)
	}
	data, err := json.Marshal(got)
	if err != nil || strings.Contains(string(data), "not for history") {
		t.Fatalf("unexpected activity output: %s, %v", data, err)
	}
	for _, raw := range []string{
		"", `{}`, `{"nodes":null}`, `{"nodes":[]}`, s.nodes + `{}`,
		strings.Replace(s.nodes, `"errors":[]`, `"errors":[{"error":"unavailable"}]`, 1),
		strings.Replace(s.nodes, `"warnings":[]`, `"warnings":[{"description":"partial"}]`, 1),
		strings.Replace(s.nodes, `"name":`, `"name":"other","name":`, 1),
		slurmList("nodes", idleNode, idleNode), slurmList("nodes", `{"name":"node01","hostname":"node01"}`),
	} {
		s.nodes = raw
		s.inspect(t, "UNKNOWN", false)
	}
}

func TestInspectNodeWorkloadUniqueTarget(t *testing.T) {
	const other = `{"name":"other","hostname":"other"}`
	const alias = `{"name":"other","hostname":"node01"}`
	const mismatch = `{"name":"node01","hostname":"other"}`
	s := idleScheduler()
	s.nodes = slurmList("nodes", other, idleNode)
	data, err := json.Marshal(s.inspect(t, "CLEAR", true))
	if err != nil || strings.Contains(string(data), "other") {
		t.Fatalf("unrelated node in result: %s, %v", data, err)
	}
	for _, rows := range [][]string{{idleNode, alias}, {alias, idleNode}, {other}, {alias}, {mismatch}, {idleNode, `{}`}, {idleNode, `null`}} {
		s.nodes = slurmList("nodes", rows...)
		s.jobs = emptyJobs
		s.inspect(t, "UNKNOWN", false)
		s.jobs = slurmList("jobs", jobRow(1, "RUNNING"))
		got := summarizeWorkload(s.inspect(t, "UNKNOWN", false), localResult(t, "v2\n2 1 1\ndone\n"))
		if len(got.Scheduler.Jobs) != 0 || got.Status != "BUSY" {
			t.Fatalf("ambiguous target: %+v", got)
		}
	}
	s.nodes = strings.TrimSuffix(slurmList("nodes", idleNode), "}")
	s.inspect(t, "UNKNOWN", false)
	s.nodes, s.failCommand = slurmList("nodes", idleNode), "show node"
	s.inspect(t, "UNKNOWN", false)
	for _, hosts := range []string{"node010", "NODE01", "node[02-03]", "", "node[", "node[2-999999999]"} {
		s := idleScheduler()
		s.jobs = slurmList("jobs", fmt.Sprintf(`{"job_id":2,"job_state":["RUNNING"],"nodes":%q,"required_nodes":"node01","scheduled_nodes":"node01"}`, hosts))
		if got := s.inspect(t, "UNKNOWN", false); len(got.Jobs) != 0 {
			t.Fatalf("misattributed %q", hosts)
		}
	}
}

func TestInspectNodeWorkloadCleanupConflict(t *testing.T) {
	for _, base := range []string{"PENDING", "COMPLETED", "CANCELLED"} {
		for _, flags := range [][]string{{base, "COMPLETING"}, {"COMPLETING", base}} {
			s := idleScheduler()
			row := jobRow(81, flags...)
			s.jobs = slurmList("jobs", row)
			got := summarizeWorkload(s.inspect(t, "UNKNOWN", false), localResult(t, "v2\ndone\n"))
			r := got.Scheduler
			if got.Status != "UNKNOWN" || !got.Local.Empty || got.Local.Status != "UNKNOWN" || !slices.Equal(r.NodeStates, []string{"IDLE"}) ||
				len(r.Jobs) != 1 || r.Jobs[0].JobID != 81 || !slices.Equal(r.Jobs[0].States, flags) {
				t.Fatalf("lost conflict for %v: %+v", flags, r)
			}
			if summarizeWorkload(r, localResult(t, "v2\n81 2 1\ndone\n")).Status != "BUSY" {
				t.Fatal("cleanup conflict erased a populated step")
			}
			s.jobs = slurmList("jobs", row, jobRow(82, "SUSPENDED"))
			s.inspect(t, "BUSY", false)
			s.jobs, s.nodes = slurmList("jobs", row), slurmList("nodes", nodeWithStates("IDLE", "COMPLETING"))
			s.inspect(t, "BUSY", false)
		}
	}
}

func TestInspectNodeWorkloadRetainedHistory(t *testing.T) {
	for _, base := range []string{"COMPLETED", "CANCELLED", "FAILED", "TIMEOUT", "NODE_FAIL", "PREEMPTED", "BOOT_FAIL", "DEADLINE", "OUT_OF_MEMORY"} {
		s := idleScheduler()
		s.jobs = slurmList("jobs", jobRow(66, base))
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, "v2\ndone\n"))
		jobs := got.Scheduler.Jobs
		if got.Status != "CLEAR" || len(jobs) != 1 || jobs[0].JobID != 66 || !slices.Equal(jobs[0].States, []string{base}) {
			t.Fatalf("retained %s: %+v", base, got.Scheduler)
		}
	}
	s := idleScheduler()
	for _, flags := range [][]string{{"COMPLETED", "STAGE_OUT"}, {"FAILED", "UNKNOWN_FLAG"}, {"PENDING"}, {"COMPLETED", "FAILED"}, {"STAGE_OUT"}, {""}} {
		s.jobs = slurmList("jobs", jobRow(2, flags...))
		s.inspect(t, "UNKNOWN", false)
	}
	for _, raw := range []string{
		"", `{}`, `{"jobs":[]`, emptyJobs + " trailing", `{"jobs":null,"errors":[],"warnings":[]}`,
		strings.Replace(emptyJobs, "Zero jobs to dump", "unexpected warning", 1),
		strings.Replace(emptyJobs, "[]", "["+jobRow(1, "COMPLETED")+"]", 1),
		slurmList("jobs", `{"job_id":1,"nodes":"node01"}`), slurmList("jobs", `{"job_state":["COMPLETED"],"nodes":"node01"}`),
	} {
		s.jobs = raw
		s.inspect(t, "UNKNOWN", false)
	}
	for _, hosts := range []string{"node01,", ",node01", "node01,,node02", "node01, node02", "node[01,]", "node[,01]", "node[01],node[]"} {
		s.jobs = slurmList("jobs", strings.Replace(jobRow(1, "COMPLETED"), "node[01-03]", hosts, 1))
		s.inspect(t, "UNKNOWN", false)
	}
	s.jobs = emptyJobs
	s.inspect(t, "CLEAR", true)
	s.jobs = slurmList("jobs", jobRow(1, "FAILED"), jobRow(2, "SUSPENDED"))
	s.inspect(t, "BUSY", false)
	s.jobs = slurmList("jobs", jobRow(1, "COMPLETED"))
	if summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, "v2\n1 0 1\ndone\n")).Status != "BUSY" {
		t.Fatal("history hid a surviving task")
	}
	s.config = strings.Replace(standardConfig, "none", "jobs", 1)
	s.inspect(t, "UNKNOWN", true)
}

func TestInspectNodeWorkloadResponsiveIdle(t *testing.T) {
	for _, states := range [][]string{
		{"DOWN"},
		{"IDLE", "NOT_RESPONDING"},
		{"DRAIN", "IDLE", "NOT_RESPONDING"},
		{"IDLE", "NOT_RESPONDING", "DYNAMIC_NORM"},
		{"DYNAMIC_NORM"},
		{"IDLE", "POWERED_DOWN"},
		{"IDLE", "POWERING_UP"},
		{"IDLE", "SOMETHING_NEW"},
		{"UNKNOWN"},
		{"DRAIN"},
	} {
		s := idleScheduler()
		s.nodes = slurmList("nodes", nodeWithStates(states...))
		got := summarizeWorkload(s.inspect(t, "UNKNOWN", false), localResult(t, "v2\ndone\n"))
		if got.Status != "UNKNOWN" || got.Local.Status != "UNKNOWN" || !got.Local.Empty || !slices.Equal(got.Scheduler.NodeStates, states) {
			t.Fatalf("unavailable node %v: %+v", states, got)
		}
		if summarizeWorkload(got.Scheduler, localResult(t, "v2\n12 1 1\ndone\n")).Status != "BUSY" {
			t.Fatal("lost surviving step")
		}
		s.jobs = slurmList("jobs", jobRow(12, "SUSPENDED"))
		s.inspect(t, "BUSY", false)
	}
	s := idleScheduler()
	for _, states := range [][]string{
		{"IDLE"},
		{"DRAIN", "IDLE"},
		{"IDLE", "RESERVED"},
		{"IDLE", "DRAIN", "DYNAMIC_NORM"},
		{"IDLE", "RESERVED", "DYNAMIC_NORM"},
	} {
		s.nodes = slurmList("nodes", nodeWithStates(states...))
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, "v2\ndone\n"))
		if got.Status != "CLEAR" || !slices.Equal(got.Scheduler.NodeStates, states) {
			t.Fatalf("idle node %v: %+v", states, got)
		}
	}
	for _, key := range []string{"alloc_cpus", "alloc_memory", "tres_used", "state"} {
		s.nodes = slurmList("nodes", strings.Replace(idleNode, key, "absent", 1))
		s.inspect(t, "UNKNOWN", false)
	}
	for _, value := range []string{`"alloc_cpus":1`, `"alloc_memory":1`, `"tres_used":"gres/gpu=1"`, `"tres_used":"mem=1G"`} {
		node := nodeWithStates("IDLE", "NOT_RESPONDING")
		key, _, _ := strings.Cut(value, ":")
		zero := "0"
		if key == `"tres_used"` {
			zero = `""`
		}
		s.nodes = slurmList("nodes", strings.Replace(node, key+":"+zero, value, 1))
		s.inspect(t, "BUSY", false)
	}
	s.nodes = slurmList("nodes", nodeWithStates("IDLE", "NOT_RESPONDING", "COMPLETING"))
	s.inspect(t, "BUSY", false)
}
