// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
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
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	workloadTarget = "node01"
	localActivity  = "slurm/inspect_local_workload"
)

// The registry counts and fetches separately. The ordinary mock always returns
// a consistent count, so allow a change between the two queries.
type inspectionRegistry struct {
	noderegistry.MockNodeRegistry
	total   *int
	lookups []noderegistry.ListNodesWithFiltersArgs
	delay   time.Duration
}

func (r *inspectionRegistry) ListNodesWithFilters(ctx workflow.Context, args noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error) {
	r.lookups = append(r.lookups, args)
	if r.delay > 0 {
		if err := workflow.NewTimer(ctx, r.delay).Get(ctx, nil); err != nil {
			return nil, err
		}
	}
	result, err := r.MockNodeRegistry.ListNodesWithFilters(ctx, args)
	if err == nil && r.total != nil {
		result.Total = *r.total
	}
	return result, err
}

type inspectionFixture struct {
	sm             *Module
	registry       *inspectionRegistry
	registryModule *noderegistry.Module
	env            *testsuite.TestWorkflowEnvironment
	local          *LocalWorkload
	localErr       error
	localRuns      int
	wantCompute    string
}

func newInspection(t *testing.T) *inspectionFixture {
	t.Helper()
	return newInspectionWithTransport(t, false)
}

func newInspectionWithTransport(t *testing.T, useTeleport bool) *inspectionFixture {
	t.Helper()
	r := &inspectionRegistry{}
	r.Nodes = []*noderegistry.DatacenterNode{{
		DatacenterNodeID: "compute", Hostname: workloadTarget, TenantUUID: tenant.DefaultTenantUUID,
		Sync: noderegistry.SyncInfo{Status: noderegistry.SyncStatusCurrent},
	}}
	w := worker.NewMockWorker()
	nr, err := noderegistry.NewModule(w, nil, metrics.NewModule(w, noop.NewMeterProvider(), "test", slogt.New(t)),
		nil, nil, nil, "", nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle), slogt.New(t))
	if err != nil {
		t.Fatal(err)
	}
	transport, err := ssh.NewModule(&ssh.ModuleConfig{
		User: "test", KnownHostsFile: "known_hosts", UseTeleport: &useTeleport,
	}, w, nr, nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	m := &Module{noderegistry: r, ssh: transport}
	m.registerWorkloadActivity(w)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetContextPropagators([]workflow.ContextPropagator{tenantcontext.NewPropagator()})
	f := &inspectionFixture{
		sm: m, registry: r, registryModule: nr, env: env,
		wantCompute: workloadTarget, local: localResult(t, emptyScopeOutput),
	}
	// A sync after the filtered listing could change the node behind this ID.
	env.RegisterActivityWithOptions(func(_ context.Context, args struct{ DatacenterNodeID string }) (struct{}, error) {
		t.Errorf("unexpected second lookup of %s by ID", args.DatacenterNodeID)
		return struct{}{}, nil
	}, activity.RegisterOptions{Name: "noderegistry/get_node_by_id"})
	env.RegisterActivityWithOptions(func(ctx context.Context, args workloadProbeArgs) (*LocalWorkload, error) {
		f.localRuns++
		if args.Host != f.wantCompute || args.Hostname != workloadTarget || args.TenantUUID != tenant.DefaultTenantUUID ||
			tenantcontext.FromActivityContext(ctx) != tenant.DefaultTenantUUID.String() {
			t.Errorf("local destination: %+v, want %q for %s", args, f.wantCompute, workloadTarget)
		}
		return f.local, f.localErr
	}, activity.RegisterOptions{Name: localActivity})
	return f
}

func (f *inspectionFixture) inspect(ctx workflow.Context) (*LocalWorkload, error) {
	return f.sm.InspectLocalWorkload(tenantcontext.WithTenantUUID(ctx, tenant.DefaultTenantUUID.String()), workloadTarget)
}

func (f *inspectionFixture) run(t *testing.T) *LocalWorkload {
	t.Helper()
	f.env.ExecuteWorkflow(f.inspect)
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var result LocalWorkload
	if err := f.env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	return &result
}

func TestLocalWorkloadWorkerOnly(t *testing.T) {
	f := newInspection(t)
	w := workertest.NewRecordingWorker()
	f.sm.registerWorkloadActivity(w)
	if len(w.Activities) != 1 || w.Activities[localActivity] == nil {
		t.Errorf("unexpected workload activities: %v", w.Activities)
	}
	var calls []string
	f.env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		calls = append(calls, info.ActivityType.Name)
		if info.StartToCloseTimeout != 2*time.Minute || info.ScheduleToCloseTimeout != 2*time.Minute || info.Attempt != 1 {
			t.Errorf("wrong probe limits: %+v", info)
		}
	})
	start := f.env.Now()
	got := f.run(t)
	if got.Status != "EMPTY" || !slices.Equal(calls, []string{localActivity}) || !f.env.Now().Equal(start) {
		t.Fatalf("result: %+v, activities: %v, elapsed: %v", got, calls, f.env.Now().Sub(start))
	}
	lookups := f.registry.lookups
	if len(lookups) != 1 || lookups[0].Page != 1 || lookups[0].PageSize != 2 || lookups[0].SyncStatus != noderegistry.SyncStatusCurrent ||
		!slices.Equal(lookups[0].ExactHostnamesFilter, []string{workloadTarget}) {
		t.Fatalf("unexpected registry lookups: %+v", lookups)
	}
}

func TestLocalWorkloadTarget(t *testing.T) {
	for _, name := range []string{"", "-option", "localhost", "LOCALHOST", "Node[01-02]", "a,b", "node01 ", "a;false", strings.Repeat("a", 254)} {
		f := newInspection(t)
		f.env.ExecuteWorkflow(f.sm.InspectLocalWorkload, name)
		if err := f.env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "hostname") || len(f.registry.lookups) != 0 {
			t.Fatalf("invalid hostname %q: error = %v, lookups = %v", name, err, f.registry.lookups)
		}
	}
	other := identity.Identity{TenantIdentity: identity.TenantIdentity{TenantID: "other", TenantUUID: "20000000-0000-0000-0000-000000000002"}}
	for _, scope := range []string{"", "bad", uuid.Nil.String(), "conflict"} {
		f := newInspection(t)
		f.env.ExecuteWorkflow(func(ctx workflow.Context) error {
			if scope == "conflict" {
				ctx = identity.WithIdentityInWorkflow(tenantcontext.WithTenantUUID(ctx, tenant.DefaultTenantUUID.String()), other)
			} else if scope != "" {
				ctx = tenantcontext.WithTenantUUID(ctx, scope)
			}
			_, err := f.sm.InspectLocalWorkload(ctx, workloadTarget)
			return err
		})
		if f.env.GetWorkflowError() == nil || f.localRuns+len(f.registry.lookups) != 0 {
			t.Fatalf("accepted tenant %q", scope)
		}
	}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.DefaultTenantUUID.String())
	for _, invalid := range []context.Context{t.Context(), tenantcontext.WithTenantUUIDInContext(t.Context(), other.TenantUUID), identity.WithIdentity(ctx, other)} {
		_, err := (&Module{}).inspectLocalWorkload(invalid, workloadProbeArgs{TenantUUID: tenant.DefaultTenantUUID})
		if app, ok := errors.AsType[*temporal.ApplicationError](err); !ok || !app.NonRetryable() || app.Type() != "WorkloadTenantMismatch" {
			t.Fatalf("activity tenant mismatch: %v", err)
		}
	}
	for _, kind := range []string{"error", "missing", "stale", "blank", "tenant", "multiple", "total zero", "total two", "second row"} {
		f := newInspection(t)
		r := f.registry
		switch kind {
		case "error":
			r.ListNodesWithFiltersErr = errors.New("lookup failed")
		case "missing":
			r.Nodes = nil
		case "stale":
			r.Nodes[0].Sync.Status = noderegistry.SyncStatusStale
		case "blank":
			r.Nodes[0].DatacenterNodeID = " "
		case "tenant":
			r.Nodes[0].TenantUUID = uuid.MustParse(other.TenantUUID)
		case "multiple", "second row":
			another := *r.Nodes[0]
			another.DatacenterNodeID = "other"
			r.Nodes = append(r.Nodes, &another)
			if kind == "second row" {
				r.total = new(1)
			}
		case "total zero":
			r.total = new(0)
		case "total two":
			r.total = new(2)
		}
		if got := f.run(t); f.localRuns != 0 || got.Status != "UNKNOWN" || got.Reason != "target_identity_unverified" {
			t.Fatalf("%s: local runs = %d, result = %+v", kind, f.localRuns, got)
		}
	}
	for _, tc := range []struct {
		name     string
		teleport bool
		compute  string
	}{
		{"native SSH", false, "192.0.2.2"},
		{"Teleport without cached ID", true, workloadTarget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newInspectionWithTransport(t, tc.teleport)
			f.registry.Nodes[0].IP = netip.MustParseAddr("192.0.2.2")
			f.wantCompute = tc.compute
			if got := f.run(t); got.Status != "EMPTY" || f.localRuns != 1 {
				t.Fatalf("local runs = %d, result = %+v", f.localRuns, got)
			}
		})
	}
	t.Run("blank address", func(t *testing.T) {
		f := newInspectionWithTransport(t, true)
		f.env.ExecuteWorkflow(func(ctx workflow.Context) error {
			_, err := f.sm.resolveWorkloadHost(ctx, &noderegistry.DatacenterNode{})
			return err
		})
		if f.env.GetWorkflowError() == nil {
			t.Fatal("accepted blank Teleport address")
		}
	})
	t.Run("remote mismatch", func(t *testing.T) {
		f := newCgroupFixture(t)
		f.hostname = "node010"
		f.write(t, stepScope+"/job_17/step_batch/user/cgroup.events", "populated 1\n")
		if got := f.inspect(t, "UNKNOWN"); got.Reason != "hostname_mismatch" || len(got.Steps) != 0 {
			t.Fatalf("accepted work from another host: %+v", got)
		}
	})
}

func TestLocalWorkloadConnectionFailure(t *testing.T) {
	for _, tc := range []struct {
		cause error
		want  string
	}{
		{context.DeadlineExceeded, "timeout"},
		{&net.DNSError{IsTimeout: true}, "timeout"},
		{errors.New("invalid timeout setting"), "local_probe_failed"},
	} {
		err := workloadConnectionError(fmt.Errorf("dial example-host: %w", tc.cause))
		failure := temporal.GetDefaultFailureConverter().ErrorToFailure(err)
		if strings.Contains(failure.GetMessage(), "example-host") || failure.GetCause() != nil || len(failure.GetApplicationFailureInfo().GetDetails().GetPayloads()) != 0 {
			t.Errorf("transport details in activity failure: %v", failure)
		}
		f := newInspection(t)
		f.localErr = err
		if got := f.run(t); got.Status != "UNKNOWN" || got.Reason != tc.want || got.Steps == nil || f.localRuns != 1 {
			t.Errorf("local connection (%v): %+v, attempts = %d", tc.cause, got, f.localRuns)
		}
	}
}

func TestLocalWorkloadBudget(t *testing.T) {
	for _, expiry := range []enumspb.TimeoutType{enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, enumspb.TIMEOUT_TYPE_START_TO_CLOSE} {
		f := newInspection(t)
		f.localErr = temporal.NewTimeoutError(expiry, nil)
		if got := f.run(t); f.localRuns != 1 || got.Status != "UNKNOWN" || got.Reason != "timeout" {
			t.Fatalf("local timeout: %+v after %d attempts", got, f.localRuns)
		}
	}
	for _, setup := range []time.Duration{100 * time.Second, 3 * time.Minute} {
		f := newInspection(t)
		f.registry.delay = setup
		var probes int
		f.env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
			probes++
			if info.StartToCloseTimeout != 20*time.Second || info.ScheduleToCloseTimeout != 20*time.Second {
				t.Errorf("renewed budget: %+v", info)
			}
		})
		f.env.OnActivity(localActivity, mock.Anything, mock.Anything).After(time.Minute).Return(f.local, nil)
		start := f.env.Now()
		got := f.run(t)
		if elapsed := f.env.Now().Sub(start); elapsed != 2*time.Minute || got.Status != "UNKNOWN" ||
			got.Reason != "timeout" || (probes == 1) != (setup < 2*time.Minute) {
			t.Fatalf("elapsed=%v probes=%d result=%+v", elapsed, probes, got)
		}
	}
	f := newInspection(t)
	f.env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx, cancel := workflow.WithCancel(ctx)
		cancel()
		_, err := f.inspect(ctx)
		return err
	})
	if err := f.env.GetWorkflowError(); !temporal.IsCanceledError(err) || len(f.registry.lookups) != 0 {
		t.Fatalf("caller cancellation: %v, lookups: %+v", err, f.registry.lookups)
	}
	f = newInspection(t)
	f.registry.delay = time.Minute
	f.env.RegisterDelayedCallback(f.env.CancelWorkflow, time.Second)
	f.env.ExecuteWorkflow(f.inspect)
	if err := f.env.GetWorkflowError(); !temporal.IsCanceledError(err) || f.localRuns != 0 {
		t.Fatalf("cancellation during setup: %v, probes: %d", err, f.localRuns)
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

func TestLocalWorkloadBoundedSteps(t *testing.T) {
	const limit = 512 << 10
	// Include JSON escaping and the omission count in the boundary measurement.
	for _, delta := range []int{-1, 0, 1} {
		step := &WorkloadStep{JobID: 1, Step: "&"}
		l := &LocalWorkload{Status: "BUSY", Steps: []*WorkloadStep{step}}
		step.Step += strings.Repeat("x", limit-payloadBytes(t, l)+delta)
		var steps stepDetails
		steps.add(step, workloadInactive)
		steps.finish(l)
		if size := payloadBytes(t, l); size > limit || delta <= 0 && size != limit+delta || (l.OmittedSteps == 1) != (delta > 0) {
			t.Errorf("boundary %+d: result size %d, omitted %d steps", delta, size, l.OmittedSteps)
		}
	}
	const count = 16000
	var local strings.Builder
	local.WriteString("v2\n")
	for i := range count {
		fmt.Fprintf(&local, "%d 0 0\n", i+1)
	}
	local.WriteString("16001 extern 1\n16002 extern+2 1\n")
	got := localResult(t, local.String()+"16003 batch 1\n"+systemdDone)
	if payloadBytes(t, got) > limit || got.Status != "BUSY" || got.OmittedSteps <= 0 || len(got.Steps)+got.OmittedSteps != count+3 ||
		len(got.Steps) < 4 || got.Steps[0].JobID != 16003 || got.Steps[1].JobID != 16001 || got.Steps[2].JobID != 16002 || got.Steps[3].Populated {
		t.Fatalf("status %s, returned %d steps and omitted %d", got.Status, len(got.Steps), got.OmittedSteps)
	}
	partial := localResult(t, "v2\n1 extern 1\nincomplete\n"+systemdDone)
	for _, r := range []*LocalWorkload{got, partial} {
		truncated, err := r.Attrs()["truncated"].ToStarValue(nil, "truncated")
		if err != nil || bool(truncated.Truth()) != (r == got) {
			t.Fatalf("truncated=%v for %d omitted steps: %v", truncated, r.OmittedSteps, err)
		}
	}
	if partial.Reason != "incomplete_scan" || len(partial.Steps) != 1 || partial.OmittedSteps != 0 {
		t.Fatalf("incomplete scan: %+v", partial)
	}
}

func TestLocalWorkloadStarlark(t *testing.T) {
	f := newInspection(t)
	f.local = localResult(t, "v2\n10 extern 1\n"+systemdDone)
	f.local.OmittedSteps = 4
	f.runStarlark(t, `
def main():
    if hasattr(slurm, "inspect_node_workload"):
        fail("unexpected old binding")
    r = slurm.inspect_local_workload(hostname="node01")
    if r.status != "UNKNOWN" or r.reason != "extern_only" or r.steps[0].job_id != 10 or r.steps[0].step != "extern" or not r.steps[0].populated:
        fail("missing step evidence")
    if not r.truncated or r.omitted_steps != 4:
        fail("missing omissions")
    for field in ["empty", "scheduler", "local", "active_systemd_scope", "active_slurmd_scope", "verified_freezer", "stdout", "stderr"]:
        if hasattr(r, field):
            fail("unexpected field: " + field)
    wrapped = slurm.inspect_local_workload("node01", maestro={"use_result": True})
    if not wrapped.is_ok() or wrapped.unwrap().status != r.status:
        fail("unexpected result wrapper")
    return [r, wrapped]
`)
	var values []json.RawMessage
	if err := f.env.GetWorkflowResult(&values); err != nil || len(values) != 2 {
		t.Fatalf("serialized results: %s, %v", values, err)
	}
	var wrapped struct {
		Type  string
		Value json.RawMessage
	}
	if err := json.Unmarshal(values[1], &wrapped); err != nil || wrapped.Type != "Ok" {
		t.Fatalf("wrapped result: %s, %v", values[1], err)
	}
	for _, raw := range []json.RawMessage{values[0], wrapped.Value} {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil || len(fields) != 4 || fields["status"] == nil ||
			fields["reason"] == nil || fields["steps"] == nil || fields["omitted_steps"] == nil {
			t.Errorf("unexpected serialized fields: %s, %v", raw, err)
		}
	}
	f = newInspection(t)
	f.registry.Nodes = nil
	f.runStarlark(t, `
def main():
    r = slurm.inspect_local_workload("node01")
    if r.status != "UNKNOWN" or r.reason != "target_identity_unverified" or r.truncated or r.steps != []:
        fail("unexpected failed lookup")
    return r
`)
	// Starlark projects even a nil slice as a list. Check the whole JSON result too.
	var failed map[string]json.RawMessage
	if err := f.env.GetWorkflowResult(&failed); err != nil || string(failed["steps"]) != "[]" || string(failed["omitted_steps"]) != "0" {
		t.Fatalf("serialized failed lookup: %s, %v", failed, err)
	}
}

func (f *inspectionFixture) runStarlark(t *testing.T, contents string) {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("slurm", f.sm)))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "workload.star", Contents: contents})
	if err != nil {
		t.Fatal(err)
	}
	f.env.ExecuteWorkflow(func(ctx workflow.Context) (any, error) {
		main, err := session.GetGlobal("main")
		if err != nil {
			return nil, err
		}
		result, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(tenantcontext.WithTenantUUID(ctx, tenant.DefaultTenantUUID.String())))
		if err != nil {
			return nil, err
		}
		return result.Value(), nil
	})
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}
