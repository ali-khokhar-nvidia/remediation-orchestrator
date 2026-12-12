// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.opentelemetry.io/otel/metric/noop"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ratelimiter"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// The registry counts and fetches separately. The ordinary mock always returns
// a consistent count, so allow a change between the two queries.
type inspectionRegistry struct {
	noderegistry.MockNodeRegistry
	total   *int
	lookups []noderegistry.ListNodesWithFiltersArgs
}

func (r *inspectionRegistry) ListNodesWithFilters(ctx workflow.Context, args noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error) {
	r.lookups = append(r.lookups, args)
	result, err := r.MockNodeRegistry.ListNodesWithFilters(ctx, args)
	if err == nil && r.total != nil && len(args.ExactHostnamesFilter) != 0 {
		result.Total = *r.total
	}
	return result, err
}

type inspectionFixture struct {
	sm                       *Module
	registry                 *inspectionRegistry
	env                      *testsuite.TestWorkflowEnvironment
	scheduler                *SchedulerWorkload
	local                    *LocalWorkload
	schedulerErr, localErr   error
	schedulerRuns, localRuns int
	wantControl, wantCompute string
}

func newInspection(t *testing.T) *inspectionFixture {
	t.Helper()
	return newInspectionWithTransport(t, false)
}

func newInspectionWithTransport(t *testing.T, useTeleport bool) *inspectionFixture {
	t.Helper()
	current := noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent}
	r := &inspectionRegistry{}
	r.Nodes = []*noderegistry.DatacenterNode{
		{DatacenterNodeID: "control", Hostname: "management", Tags: []string{"control-host"}, Sync: current},
		{DatacenterNodeID: "compute", Hostname: workloadTarget, Sync: current},
	}
	w := worker.NewMockWorker()
	nr, err := noderegistry.NewModule(w, nil, metrics.NewModule(w, noop.NewMeterProvider(), "test", slogt.New(t)),
		nil, nil, nil, "", nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	if err != nil {
		t.Fatal(err)
	}
	transport, err := ssh.NewModule(&ssh.ModuleConfig{
		User: "test", KnownHostsFile: "known_hosts", UseTeleport: &useTeleport,
	}, w, nr, nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	m := &Module{noderegistry: r, ssh: transport, scontrolNodeTag: "control-host", disableRateLimiter: true}
	m.resolveScontrolHostFn = m.resolveScontrolHost
	m.registerWorkloadActivities(w)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	f := &inspectionFixture{
		sm: m, registry: r, env: env,
		wantControl: "management", wantCompute: workloadTarget,
		scheduler: idleScheduler().inspect(t, "CLEAR", true),
		local:     localResult(t, emptyScopeOutput),
	}
	// A sync after the filtered listing can change both the address and the tags.
	env.RegisterActivityWithOptions(func(_ context.Context, args struct{ DatacenterNodeID string }) (map[string]any, error) {
		t.Errorf("unexpected second lookup of %s by ID", args.DatacenterNodeID)
		return map[string]any{"DatacenterNode": &noderegistry.DatacenterNode{
			DatacenterNodeID: args.DatacenterNodeID, Version: 1, Sync: current,
			Hostname: "changed-" + args.DatacenterNodeID, IP: netip.MustParseAddr("192.0.2.99"),
		}}, nil
	}, activity.RegisterOptions{Name: "noderegistry/get_node_by_id"})
	env.RegisterActivityWithOptions(func(_ context.Context, args workloadProbeArgs) (*SchedulerWorkload, error) {
		f.schedulerRuns++
		if args.Host != f.wantControl || args.Hostname != workloadTarget {
			t.Errorf("scheduler destination: %+v, want %s for %s", args, f.wantControl, workloadTarget)
		}
		return f.scheduler, f.schedulerErr
	}, activity.RegisterOptions{Name: "slurm/inspect_scheduler_workload"})
	env.RegisterActivityWithOptions(func(_ context.Context, args workloadProbeArgs) (*LocalWorkload, error) {
		f.localRuns++
		if args.Host != f.wantCompute || args.Hostname != workloadTarget {
			t.Errorf("local destination: %+v, want %s for %s", args, f.wantCompute, workloadTarget)
		}
		return f.local, f.localErr
	}, activity.RegisterOptions{Name: "slurm/inspect_local_workload"})
	return f
}

func (f *inspectionFixture) run(t *testing.T) *NodeWorkload {
	t.Helper()
	f.env.ExecuteWorkflow(f.sm.InspectNodeWorkload, workloadTarget)
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var result NodeWorkload
	if err := f.env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	return &result
}

func TestInspectNodeWorkloadSummary(t *testing.T) {
	for _, pair := range []struct{ scheduler, local, want string }{
		{"BUSY", "BUSY", "BUSY"},
		{"BUSY", "CLEAR", "BUSY"},
		{"BUSY", "UNKNOWN", "BUSY"},
		{"CLEAR", "BUSY", "BUSY"},
		{"CLEAR", "CLEAR", "CLEAR"},
		{"CLEAR", "UNKNOWN", "UNKNOWN"},
		{"UNKNOWN", "BUSY", "BUSY"},
		{"UNKNOWN", "CLEAR", "UNKNOWN"},
		{"UNKNOWN", "UNKNOWN", "UNKNOWN"},
	} {
		got := summarizeWorkload(&SchedulerWorkload{Status: pair.scheduler}, &LocalWorkload{Status: pair.local})
		if got.Status != pair.want || got.Scheduler.Status != pair.scheduler || got.Local.Status != pair.local {
			t.Errorf("summary(%s, %s) = %s, want %s", pair.scheduler, pair.local, got.Status, pair.want)
		}
	}
	f := newInspection(t)
	got := f.run(t)
	if got.Status != "CLEAR" || !got.Local.Empty || f.schedulerRuns != 1 || f.localRuns != 1 {
		t.Fatalf("complete inspection: %+v", got)
	}
}

func TestInspectNodeWorkloadIdentity(t *testing.T) {
	for _, name := range []string{"", "-option", "localhost", "LOCALHOST", "Node[01-02]", "a,b", "node01 ", "a;false", strings.Repeat("a", 254)} {
		f := newInspection(t)
		f.env.ExecuteWorkflow(f.sm.InspectNodeWorkload, name)
		if err := f.env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "hostname") || len(f.registry.lookups) != 0 {
			t.Fatalf("invalid hostname %q: error = %v, lookups = %v", name, err, f.registry.lookups)
		}
	}
	for _, kind := range []string{"missing", "stale", "blank", "multiple", "total zero", "total two", "second row"} {
		f := newInspection(t)
		r := f.registry
		switch kind {
		case "missing":
			r.Nodes = r.Nodes[:1]
		case "stale":
			r.Nodes[1].Sync.Status = noderegistry.SyncStatusStale
		case "blank":
			r.Nodes[1].DatacenterNodeID = " "
		case "multiple", "second row":
			another := *r.Nodes[1]
			another.DatacenterNodeID = "other"
			r.Nodes = append(r.Nodes, &another)
			if kind == "second row" {
				one := 1
				r.total = &one
			}
		case "total zero":
			r.total = new(int)
		case "total two":
			two := 2
			r.total = &two
		}
		f.scheduler = &SchedulerWorkload{Status: "BUSY"}
		got := f.run(t)
		if f.localRuns != 0 || f.schedulerRuns != 1 || got.Local.Status != "UNKNOWN" || got.Local.Reason == "" || got.Status != "BUSY" {
			t.Fatalf("%s: local runs = %d, result = %+v", kind, f.localRuns, got)
		}
		if !slices.ContainsFunc(r.lookups, func(a noderegistry.ListNodesWithFiltersArgs) bool {
			return a.Page == 1 && a.PageSize == 2 && a.SyncStatus == noderegistry.SyncStatusCurrent && slices.Equal(a.ExactHostnamesFilter, []string{workloadTarget})
		}) {
			t.Fatalf("missing exact registry lookup: %+v", r.lookups)
		}
	}
}

func TestInspectNodeWorkloadVerifiedAddresses(t *testing.T) {
	for _, tc := range []struct {
		name     string
		teleport bool
		control  string
		compute  string
	}{
		{"native SSH", false, "192.0.2.1", "192.0.2.2"},
		{"Teleport", true, "management", workloadTarget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newInspectionWithTransport(t, tc.teleport)
			f.registry.Nodes[0].IP = netip.MustParseAddr("192.0.2.1")
			f.registry.Nodes[1].IP = netip.MustParseAddr("192.0.2.2")
			f.wantControl, f.wantCompute = tc.control, tc.compute
			if got := f.run(t); got.Status != "CLEAR" || f.schedulerRuns != 1 || f.localRuns != 1 {
				t.Fatalf("scheduler = %+v, local = %+v", got.Scheduler, got.Local)
			}
		})
	}

	f := newInspection(t)
	f.registry.Nodes[0].Hostname = ""
	f.local = localResult(t, "v2\n92 batch 1\ndone\n")
	if got := f.run(t); f.schedulerRuns != 0 || got.Scheduler.Reason != "control_address_unavailable" || got.Status != "BUSY" {
		t.Fatalf("missing control address: scheduler = %+v, local = %+v", got.Scheduler, got.Local)
	}
}

func TestInspectNodeWorkloadOneAttempt(t *testing.T) {
	for _, source := range []string{"scheduler", "local", "missing control", "missing tag"} {
		f := newInspection(t)
		f.local = localResult(t, "v2\n92 batch 1\ndone\n")
		f.scheduler = &SchedulerWorkload{Status: "BUSY"}
		wantScheduler := 1
		switch source {
		case "scheduler":
			f.schedulerErr = errors.New("transient transport failure")
		case "local":
			f.localErr = errors.New("transient transport failure")
		case "missing control":
			f.registry.Nodes = f.registry.Nodes[1:]
			wantScheduler = 0
		case "missing tag":
			f.sm.scontrolNodeTag = ""
			wantScheduler = 0
		}
		if wantScheduler == 1 {
			f.sm.disableRateLimiter = false
			mockRateLimitGrant(t, f.env, ratelimiter.GetWorkflowName(slurmRateLimiterIdentifier), false)
		}
		got := f.run(t)
		f.env.AssertExpectations(t)
		if got.Status != "BUSY" || f.schedulerRuns != wantScheduler || f.localRuns != 1 {
			t.Fatalf("%s failure: scheduler runs = %d, local runs = %d, status = %s", source, f.schedulerRuns, f.localRuns, got.Status)
		}
		if source == "local" && got.Local.Status != "UNKNOWN" || source != "local" && got.Scheduler.Status != "UNKNOWN" {
			t.Fatalf("%s failure not reported: %+v", source, got)
		}
	}
}

func TestInspectNodeWorkloadConnectionFailure(t *testing.T) {
	for _, tc := range []struct {
		cause            error
		scheduler, local string
	}{
		{context.DeadlineExceeded, "timeout", "timeout"},
		{&net.DNSError{IsTimeout: true}, "timeout", "timeout"},
		{errors.New("invalid timeout setting"), "scheduler_probe_failed", "local_probe_failed"},
	} {
		err := workloadConnectionError(fmt.Errorf("dial example-host: %w", tc.cause))
		failure := temporal.GetDefaultFailureConverter().ErrorToFailure(err)
		if strings.Contains(failure.GetMessage(), "example-host") || failure.GetCause() != nil || len(failure.GetApplicationFailureInfo().GetDetails().GetPayloads()) != 0 {
			t.Errorf("transport details in activity failure: %v", failure)
		}
		f := newInspection(t)
		f.schedulerErr = err
		f.local = localResult(t, "v2\n92 batch 1\ndone\n")
		if got := f.run(t); got.Status != "BUSY" || got.Scheduler.Status != "UNKNOWN" || got.Scheduler.Reason != tc.scheduler || f.schedulerRuns != 1 {
			t.Errorf("scheduler connection (%v): %+v, %+v", tc.cause, got.Scheduler, got.Local)
		}
		f = newInspection(t)
		f.localErr = err
		if got := f.run(t); got.Status != "UNKNOWN" || got.Local.Status != "UNKNOWN" || got.Local.Reason != tc.local || f.localRuns != 1 {
			t.Errorf("local connection (%v): %+v, %+v", tc.cause, got.Scheduler, got.Local)
		}
	}
}

func TestInspectNodeWorkloadProbeDeadline(t *testing.T) {
	for _, expiry := range []enumspb.TimeoutType{enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, enumspb.TIMEOUT_TYPE_START_TO_CLOSE} {
		for _, source := range []string{"scheduler", "local", "local without positive"} {
			f := newInspection(t)
			started := 0
			f.env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				started++
				if info.StartToCloseTimeout != 2*time.Minute || info.ScheduleToCloseTimeout != 2*time.Minute || info.Attempt != 1 {
					t.Errorf("wrong probe limits: %+v", info)
				}
			})
			timeout := temporal.NewTimeoutError(expiry, nil)
			if source == "scheduler" {
				f.schedulerErr = timeout
				f.local = localResult(t, "v2\n73 interactive 1\ndone\n")
			} else {
				f.localErr = timeout
				if source == "local" {
					s := idleScheduler()
					s.jobs = slurmList("jobs", jobRow(15, "SUSPENDED"))
					f.scheduler = s.inspect(t, "BUSY", false)
				}
			}
			got := f.run(t)
			if started != 2 {
				t.Fatalf("activity starts = %d, want two", started)
			}
			if source == "scheduler" {
				if got.Status != "BUSY" || got.Scheduler.Status != "UNKNOWN" || got.Scheduler.Reason != "timeout" ||
					len(got.Local.Steps) != 1 || got.Local.Steps[0].JobID != 73 || got.Local.Steps[0].Step != "interactive" {
					t.Fatalf("scheduler timeout: %+v, %+v", got.Scheduler, got.Local)
				}
			} else if got.Local.Status != "UNKNOWN" || got.Local.Reason != "timeout" ||
				source == "local" && (got.Status != "BUSY" || len(got.Scheduler.Jobs) != 1 || got.Scheduler.Jobs[0].JobID != 15 || got.Scheduler.Jobs[0].States[0] != "SUSPENDED") ||
				source != "local" && got.Status != "UNKNOWN" {
				t.Fatalf("local timeout: %+v, %+v", got.Scheduler, got.Local)
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	responses := idleScheduler().responses(t)
	for _, timeoutAt := range []int{2, 3} {
		var calls int
		result := inspectScheduler(ctx, workloadTarget, func(commandCtx context.Context, _ string, read func(io.Reader) error) error {
			if commandCtx != ctx {
				t.Error("probe renewed the command budget")
			}
			calls++
			if err := read(strings.NewReader(responses[calls-1])); err != nil {
				return err
			}
			if calls == timeoutAt {
				return context.DeadlineExceeded
			}
			return nil
		})
		if calls != timeoutAt || result.Status != "UNKNOWN" || result.Reason != "timeout" {
			t.Fatalf("timeout on command %d: %d commands, result %+v", timeoutAt, calls, result)
		}
	}
	f := newInspection(t)
	f.env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx, cancel := workflow.WithCancel(ctx)
		cancel()
		_, err := f.sm.InspectNodeWorkload(ctx, workloadTarget)
		return err
	})
	if err := f.env.GetWorkflowError(); !temporal.IsCanceledError(err) || len(f.registry.lookups) != 0 {
		t.Fatalf("caller cancellation: %v, lookups: %+v", err, f.registry.lookups)
	}
}

func payloadBytes(t *testing.T, v any) int {
	t.Helper()
	p, err := converter.GetDefaultDataConverter().ToPayload(v)
	if err != nil {
		t.Fatal(err)
	}
	return len(p.GetData())
}

func TestInspectNodeWorkloadBoundedDetails(t *testing.T) {
	const limit = 512 << 10
	// Measure exactly at the boundary including escaped characters and the
	// omission counter, independently of the distribution of real step IDs.
	for _, delta := range []int{-1, 0, 1} {
		job := &WorkloadJob{JobID: 1, States: []string{"<", "x"}}
		s := &SchedulerWorkload{Status: "UNKNOWN", Reason: "unrecognized", Jobs: []*WorkloadJob{job}}
		job.States[1] = strings.Repeat("x", limit-payloadBytes(t, s)+delta+1)
		step := &WorkloadStep{JobID: 1, Step: "&"}
		l := &LocalWorkload{Status: "BUSY", Steps: []*WorkloadStep{step}}
		step.Step += strings.Repeat("x", limit-payloadBytes(t, l)+delta)
		var jobs workloadDetails[*WorkloadJob]
		jobs.add(job, 0)
		jobs.finish(s, &s.Jobs, &s.OmittedJobs)
		var steps workloadDetails[*WorkloadStep]
		steps.add(step, 0)
		steps.finish(l, &l.Steps, &l.OmittedSteps)
		for _, size := range []int{payloadBytes(t, s), payloadBytes(t, l)} {
			if size > limit || delta <= 0 && size != limit+delta {
				t.Errorf("result size %d, boundary %+d", size, delta)
			}
		}
		if (s.OmittedJobs == 1) != (delta > 0) || (l.OmittedSteps == 1) != (delta > 0) {
			t.Errorf("boundary %+d: omitted %d jobs, %d steps", delta, s.OmittedJobs, l.OmittedSteps)
		}
	}
	const count = 16000
	rows := make([]string, count+1)
	var local strings.Builder
	local.WriteString("v2\n")
	for i := range count {
		rows[i] = jobRow(i+1, "COMPLETED")
		fmt.Fprintf(&local, "%d 0 0\n", i+1)
	}
	for _, tc := range []struct{ state, status string }{{"RUNNING", "BUSY"}, {"COMPLETING", "UNKNOWN"}, {"FAILED", "CLEAR"}} {
		s := idleScheduler()
		rows[count] = jobRow(count+1, tc.state)
		if tc.state == "COMPLETING" {
			rows[count] = jobRow(count+1, "PENDING", "COMPLETING")
		}
		s.jobs = slurmList("jobs", rows...)
		r := s.inspect(t, tc.status, tc.status == "CLEAR")
		if payloadBytes(t, r) > limit || r.OmittedJobs <= 0 || len(r.Jobs)+r.OmittedJobs != count+1 ||
			tc.status != "CLEAR" && r.Jobs[0].JobID != count+1 {
			t.Fatalf("%s: returned %d jobs and omitted %d", tc.state, len(r.Jobs), r.OmittedJobs)
		}
		if tc.status == "CLEAR" {
			if summarizeWorkload(r, localResult(t, emptyScopeOutput)).Status != "CLEAR" {
				t.Fatal("limited history changed the finding")
			}
			s.jobs = strings.TrimSuffix(s.jobs, "}")
			if failed := s.inspect(t, "UNKNOWN", false); len(failed.Jobs) != 0 || failed.OmittedJobs != 0 {
				t.Errorf("failed queue returned %d jobs and omitted %d", len(failed.Jobs), failed.OmittedJobs)
			}
		}
	}
	for _, label := range []string{"batch", "extern"} {
		r := localResult(t, local.String()+"16001 "+label+" 1\ndone\n")
		if payloadBytes(t, r) > limit || r.OmittedSteps <= 0 || len(r.Steps)+r.OmittedSteps != count+1 || r.Steps[0].JobID != count+1 ||
			label == "batch" && r.Status != "BUSY" || label == "extern" && r.Reason != "extern_only" {
			t.Fatalf("%s: status %s, returned %d steps and omitted %d", label, r.Status, len(r.Steps), r.OmittedSteps)
		}
	}
	s := idleScheduler()
	for i := range count {
		rows[i] = jobRow(i+1, "PENDING")
	}
	rows[count] = jobRow(count+1, "COMPLETED", "COMPLETING")
	s.jobs = slurmList("jobs", rows...)
	if r := s.inspect(t, "UNKNOWN", false); r.Reason != "cleanup_conflict" || len(r.Jobs) == 0 || r.Jobs[0].JobID != count+1 {
		t.Error("inconclusive rows displaced the cleanup conflict that determined the result")
	}

	s = idleScheduler()
	s.nodes = slurmList("nodes", strings.Replace(idleNode, `"tres_used":""`, `"tres_used":"cpu=1,`+strings.Repeat("x", limit)+`"`, 1))
	r := s.inspect(t, "BUSY", false)
	truncated, err := r.Attrs()["truncated"].ToStarValue(nil, "truncated")
	if err != nil || !bool(truncated.Truth()) || r.OmittedJobs != 0 || payloadBytes(t, r) > limit {
		t.Errorf("oversized node detail: truncated=%v, omitted jobs=%d, error=%v", truncated, r.OmittedJobs, err)
	}
}

func TestInspectNodeWorkloadStarlark(t *testing.T) {
	f := newInspection(t)
	s := idleScheduler()
	s.jobs = slurmList("jobs", jobRow(9, "RUNNING"))
	f.scheduler = s.inspect(t, "BUSY", false)
	f.scheduler.OmittedJobs = 3
	f.local = localResult(t, "v2\n10 extern 1\ndone\n")
	f.local.OmittedSteps = 4
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("slurm", scriptrt.ModuleFunc(f.sm.Doc(), f.sm.ToStarDict, f.sm.StarTypes()...))))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "workload.star", Contents: `
def main():
    r = slurm.inspect_node_workload(hostname="node01")
    s, l = r.scheduler, r.local
    if r.status != "BUSY" or s.status != "BUSY" or s.jobs[0].job_id != 9 or s.jobs[0].states != ["RUNNING"]:
        fail("missing job")
    if s.node_states != ["IDLE"] or s.alloc_cpus != 0 or s.alloc_memory != 0 or s.tres_used != "":
        fail("missing allocation")
    if l.status != "UNKNOWN" or l.empty or l.reason != "extern_only" or l.steps[0].job_id != 10 or l.steps[0].step != "extern" or not l.steps[0].populated:
        fail("missing step")
    if not s.truncated or s.omitted_jobs != 3 or not l.truncated or l.omitted_steps != 4:
        fail("missing omissions")
    if hasattr(s, "stdout") or hasattr(l, "stderr") or hasattr(s.jobs[0], "comment"):
        fail("unprojected output")
`})
	if err != nil {
		t.Fatal(err)
	}
	f.env.ExecuteWorkflow(func(ctx workflow.Context) error {
		main, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		_, err = session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		return err
	})
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
