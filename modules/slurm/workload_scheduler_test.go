// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"compress/gzip"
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

func (s *schedulerInput) responses(t *testing.T) []string {
	t.Helper()
	var nodes strings.Builder
	w := gzip.NewWriter(&nodes)
	if _, err := io.WriteString(w, s.nodes); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return []string{s.jobs, nodes.String(), s.config}
}

func (s *schedulerInput) inspect(t *testing.T, wantStatus string, wantConfig bool) *SchedulerWorkload {
	t.Helper()
	s.commands = nil
	responses := s.responses(t)
	want := []string{"squeue --local --all --states=all --json=latest -w", "scontrol --all --json=latest show node"}
	if wantConfig {
		want = append(want, "scontrol show config")
	}
	got := inspectScheduler(t.Context(), workloadTarget, func(_ context.Context, command string, read func(io.Reader) error) error {
		i := len(s.commands)
		s.commands = append(s.commands, command)
		if i >= len(want) || !strings.Contains(command, want[i]) || strings.Contains(command, "sudo") {
			t.Fatalf("unexpected command %q, want %v", command, want)
		}
		if err := read(strings.NewReader(responses[i])); err != nil {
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
		{"IDLE", "RESERVED", "DRAIN", "COMPLETING", "MAINTENANCE"},
		{"IDLE", "CLOUD", "COMPLETING"},
		{"IDLE", "DYNAMIC_NORM", "COMPLETING"},
	} {
		s := idleScheduler()
		s.nodes = slurmList("nodes", nodeWithStates(states...))
		s.inspect(t, "BUSY", false)
	}
}

func TestInspectNodeWorkloadFailedQueue(t *testing.T) {
	row := jobRow(42, "RUNNING")
	valid := slurmList("jobs", row)
	for _, tc := range []struct{ name, jobs, failCommand string }{
		{"error before jobs", `{"errors":[{}],"jobs":[` + row + `],"warnings":[]}`, ""},
		{"error after jobs", `{"jobs":[` + row + `],"errors":[{}],"warnings":[]}`, ""},
		{"unexpected warning", strings.Replace(valid, `"warnings":[]`, `"warnings":[{"description":"partial"}]`, 1), ""},
		{"duplicate jobs", strings.TrimSuffix(valid, "}") + `,"jobs":[]}`, ""},
		{"truncated JSON", strings.TrimSuffix(valid, "}"), ""},
		{"nonzero exit", valid, "squeue"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := idleScheduler()
			s.jobs, s.failCommand = tc.jobs, tc.failCommand
			s.nodes = slurmList("nodes", nodeWithStates("ALLOCATED"))
			allocated := s.inspect(t, "BUSY", false)
			if allocated.Reason != "node_allocated_or_completing" || len(allocated.Jobs) != 0 || allocated.OmittedJobs != 0 {
				t.Errorf("allocation with failed queue: %+v", allocated)
			}
			s.nodes = slurmList("nodes", idleNode)
			idle := s.inspect(t, "UNKNOWN", false)
			if idle.Reason != "queue_read_failed" || len(idle.Jobs) != 0 || idle.OmittedJobs != 0 || !slices.Equal(idle.NodeStates, []string{"IDLE"}) {
				t.Errorf("idle node with failed queue: %+v", idle)
			}
			if got := summarizeWorkload(idle, localResult(t, "v2\n73 batch 1\ndone\n")); got.Status != "BUSY" {
				t.Fatal("failed queue hid a populated local step")
			}
		})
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
	for i, want := range []string{
		"squeue --local --all --states=all --json=latest -w node01",
		"scontrol --all --json=latest show node",
		"scontrol show config",
	} {
		cmd := prelude + s.commands[i]
		if i == 1 {
			cmd += " | gzip -dc"
		}
		output, err := exec.CommandContext(t.Context(), "/bin/bash", "-o", "pipefail", "-c", cmd).CombinedOutput()
		if err != nil || strings.TrimSpace(string(output)) != strings.ReplaceAll(want, " ", "\n") {
			t.Errorf("command %d: %q, %v, want %q", i, output, err, want)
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
		got := summarizeWorkload(s.inspect(t, want, false), localResult(t, emptyScopeOutput))
		if !got.Local.Empty || got.Local.Status != "UNKNOWN" || got.Local.Reason != "config_not_checked" {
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
		got = summarizeWorkload(s.inspect(t, "UNKNOWN", true), localResult(t, emptyScopeOutput))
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
		"", `{}`, `{"nodes":null}`, `{"nodes":[]}`, s.nodes + `{}`, strings.TrimSuffix(s.nodes, "}"),
		strings.Replace(s.nodes, `"errors":[]`, `"errors":[{"error":"unavailable"}]`, 1),
		strings.Replace(s.nodes, `"warnings":[]`, `"warnings":[{"description":"partial"}]`, 1),
		strings.Replace(s.nodes, `"name":`, `"name":"other","name":`, 1),
	} {
		s.nodes = raw
		if got := s.inspect(t, "UNKNOWN", false); got.Reason != "node_read_failed" || got.AllocCPUs != nil || len(got.Jobs) != 0 {
			t.Errorf("invalid node response %q: %+v", raw, got)
		}
	}
	s.nodes = slurmList("nodes", `{"name":"node01","hostname":"node01"}`)
	if got := s.inspect(t, "UNKNOWN", false); got.Reason != "node_unverified" {
		t.Errorf("verified identity without allocation data: %+v", got)
	}
}

func TestInspectNodeWorkloadInventoryIntegrity(t *testing.T) {
	s := idleScheduler()
	s.jobs = slurmList("jobs", jobRow(42, "RUNNING"))
	s.nodes = slurmList("nodes", nodeWithStates("ALLOCATED"))
	compressed := s.responses(t)[1]
	badCRC := []byte(compressed)
	badCRC[len(badCRC)-8] ^= 1
	for _, tc := range []struct{ name, data string }{
		{"raw JSON", s.nodes},
		{"truncated trailer", compressed[:len(compressed)-1]},
		{"bad checksum", string(badCRC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := inspectScheduler(t.Context(), workloadTarget, func(_ context.Context, cmd string, read func(io.Reader) error) error {
				if strings.Contains(cmd, "squeue ") {
					return read(strings.NewReader(s.jobs))
				}
				if !strings.Contains(cmd, "show node") {
					t.Fatalf("unexpected command %q", cmd)
				}
				return read(strings.NewReader(tc.data))
			})
			if got.Status != "UNKNOWN" || got.Reason != "node_read_failed" || len(got.Jobs) != 0 || len(got.NodeStates) != 0 || got.AllocCPUs != nil {
				t.Fatalf("untrusted inventory: %+v", got)
			}
		})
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
	for _, rows := range [][]string{
		{},
		{other},
		{alias},
		{mismatch},
		{idleNode, idleNode},
		{idleNode, alias},
		{alias, idleNode},
		{idleNode, `{}`},
		{idleNode, `null`},
	} {
		s.nodes = slurmList("nodes", rows...)
		s.jobs = emptyJobs
		s.inspect(t, "UNKNOWN", false)
		s.jobs = slurmList("jobs", jobRow(1, "RUNNING"))
		got := summarizeWorkload(s.inspect(t, "UNKNOWN", false), localResult(t, "v2\n2 1 1\ndone\n"))
		if got.Scheduler.Reason != "node_identity_unverified" || len(got.Scheduler.Jobs) != 0 || got.Status != "BUSY" {
			t.Fatalf("unverified target %v: %s, scheduler = %+v", rows, got.Status, got.Scheduler)
		}
	}
	s.nodes, s.failCommand = slurmList("nodes", idleNode), "show node"
	if got := s.inspect(t, "UNKNOWN", false); got.Reason != "node_read_failed" || len(got.Jobs) != 0 {
		t.Errorf("failed node command after a valid response: %+v", got)
	}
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
			got := summarizeWorkload(s.inspect(t, "UNKNOWN", false), localResult(t, emptyScopeOutput))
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
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, emptyScopeOutput))
		jobs := got.Scheduler.Jobs
		if got.Status != "CLEAR" || len(jobs) != 1 || jobs[0].JobID != 66 || !slices.Equal(jobs[0].States, []string{base}) {
			t.Fatalf("retained %s: %+v", base, got.Scheduler)
		}
	}
	s := idleScheduler()
	for _, flags := range [][]string{
		{"STOPPED", "FAILED"},
		{"PENDING", "STOPPED"},
		{"COMPLETED", "STAGE_OUT"},
		{"FAILED", "UNKNOWN_FLAG"},
		{"PENDING"},
		{"COMPLETED", "FAILED"},
		{"STAGE_OUT"},
		{""},
	} {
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

func TestInspectNodeWorkloadLateStop(t *testing.T) {
	s := idleScheduler()
	states := []string{"CANCELLED", "STOPPED"}
	cancelled := jobRow(42, states...)
	s.jobs = slurmList("jobs", cancelled)
	r := s.inspect(t, "UNKNOWN", false)
	if r.Reason != "job_unverified" || len(r.Jobs) != 1 || r.Jobs[0].JobID != 42 || !slices.Equal(r.Jobs[0].States, states) {
		t.Fatalf("lost conflicting job evidence: %+v", r)
	}
	if summarizeWorkload(r, localResult(t, emptyScopeOutput)).Status != "UNKNOWN" {
		t.Fatal("empty scan resolved a conflicting job")
	}
	if summarizeWorkload(r, localResult(t, "v2\n42 batch 1\ndone\n")).Status != "BUSY" {
		t.Fatal("cancelled job hid a surviving step")
	}
	s.jobs = slurmList("jobs", cancelled, jobRow(43, "RUNNING", "STOPPED"))
	if got := s.inspect(t, "BUSY", false); len(got.Jobs) != 2 || got.Jobs[0].JobID != 43 {
		t.Fatalf("active job must come first: %+v", got.Jobs)
	}
	s.jobs, s.nodes = slurmList("jobs", cancelled), slurmList("nodes", nodeWithStates("ALLOCATED"))
	s.inspect(t, "BUSY", false)
}

func TestInspectNodeWorkloadResponsiveIdle(t *testing.T) {
	for _, states := range [][]string{
		{"DOWN"},
		{"DOWN", "RESERVED", "MAINTENANCE"},
		{"IDLE", "NOT_RESPONDING"},
		{"DRAIN", "IDLE", "NOT_RESPONDING"},
		{"IDLE", "RESERVED", "DRAIN", "NOT_RESPONDING", "MAINTENANCE"},
		{"IDLE", "NOT_RESPONDING", "BLOCKED"},
		{"IDLE", "NOT_RESPONDING", "DYNAMIC_NORM"},
		{"IDLE", "CLOUD", "NOT_RESPONDING"},
		{"IDLE", "CLOUD", "POWERED_DOWN"},
		{"IDLE", "CLOUD", "POWERING_DOWN"},
		{"IDLE", "CLOUD", "POWERING_UP"},
		{"DYNAMIC_NORM"},
		{"IDLE", "POWERED_DOWN"},
		{"IDLE", "POWERING_UP"},
		{"IDLE", "SOMETHING_NEW"},
		{"UNKNOWN"},
		{"DRAIN"},
	} {
		s := idleScheduler()
		s.nodes = slurmList("nodes", nodeWithStates(states...))
		got := summarizeWorkload(s.inspect(t, "UNKNOWN", false), localResult(t, emptyScopeOutput))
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
		{"IDLE", "RESERVED", "DRAIN", "MAINTENANCE"},
		{"IDLE", "RESERVED", "MAINTENANCE"},
		{"IDLE", "BLOCKED"},
		{"IDLE", "CLOUD"},
		{"IDLE", "CLOUD", "DRAIN", "DYNAMIC_NORM"},
		{"IDLE", "DRAIN", "DYNAMIC_NORM"},
		{"IDLE", "RESERVED", "DYNAMIC_NORM"},
	} {
		s.nodes = slurmList("nodes", nodeWithStates(states...))
		got := summarizeWorkload(s.inspect(t, "CLEAR", true), localResult(t, emptyScopeOutput))
		if got.Status != "CLEAR" || !slices.Equal(got.Scheduler.NodeStates, states) {
			t.Fatalf("idle node %v: %+v", states, got)
		}
	}
	for _, key := range []string{"alloc_cpus", "alloc_memory", "tres_used", "state"} {
		s.nodes = slurmList("nodes", strings.Replace(idleNode, key, "absent", 1))
		s.inspect(t, "UNKNOWN", false)
	}
	s.nodes = slurmList("nodes", strings.Replace(idleNode, `"tres_used":""`, `"tres_used":null`, 1))
	if got := s.inspect(t, "UNKNOWN", false); got.Reason != "node_unverified" || got.TRESUsed != nil {
		t.Fatalf("unexpected null tres_used: %+v", got)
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
