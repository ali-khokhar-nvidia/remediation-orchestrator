// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	tenantA = "11111111-1111-4111-8111-111111111111"
	tenantB = "22222222-2222-4222-8222-222222222222"
)

var (
	svc   = Service{Endpoint: "satellite", Name: "inventory"}
	other = Service{Endpoint: "satellite", Name: "other"}
)

func initialCatalog() Catalog {
	return Catalog{Revision: 1, Description: "initial", Services: []Service{svc, other}}
}

func newStore(t *testing.T) Store {
	t.Helper()
	s := Store{Pool: dbtest.NewMaestroTestDB(t)}
	for _, tenant := range []string{tenantA, tenantB} {
		if err := tenantstore.NewPgxTenantStore(s.Pool).UpsertDefaultTenant(t.Context(), uuid.MustParse(tenant), "tenant-"+tenant[:8], "[modules.nexus]\n"); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func apply(t *testing.T, s Store, c Catalog) Plan {
	t.Helper()
	p, err := s.Plan(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	p, err = s.Apply(t.Context(), c, p.Acceptance)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func execution(id string) Execution {
	return Execution{Namespace: "test", WorkflowID: id, RunID: id + "-run"}
}

func acquire(t *testing.T, s Store, tenant string, service Service, id string) {
	t.Helper()
	if err := s.Acquire(t.Context(), tenant, service, execution(id)); err != nil {
		t.Fatal(err)
	}
}

func TestCatalogRemovalRequiresExactAcceptanceAndIsDurable(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "a")
	acquire(t, s, tenantB, svc, "b")
	acquire(t, s, tenantA, other, "unrelated")
	c.Revision = 2
	c.Description = "remove inventory"
	c.Services = []Service{other}
	p, err := s.Plan(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Removals) != 1 || p.AffectedCount != 2 || len(p.Affected) != 2 || p.Acceptance == "" {
		t.Fatalf("plan=%+v", p)
	}
	if _, err = s.Apply(t.Context(), c, ""); err == nil {
		t.Fatal("unaccepted removal succeeded")
	}
	if _, err = s.Apply(t.Context(), c, "unrelated-token"); err == nil {
		t.Fatal("wrong acceptance succeeded")
	}
	acquire(t, s, tenantA, svc, "still-enabled")
	apply(t, s, c)
	// A fresh Store models another NRO instance; it must observe the tombstones.
	restarted := Store{Pool: s.Pool}
	if err = restarted.Acquire(t.Context(), tenantA, svc, execution("new")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("acquire retired=%v", err)
	}
	pending, err := retiredDependencies(t, restarted)
	if err != nil || len(pending) != 3 {
		t.Fatalf("pending=%+v err=%v", pending, err)
	}
	for _, p := range pending {
		if !strings.Contains(p.Reason, "remove inventory") || !strings.Contains(p.Reason, "cannot continue") {
			t.Fatalf("reason=%s", p.Reason)
		}
	}
	acquire(t, s, tenantA, other, "still-working")
	if _, err := s.Apply(t.Context(), initialCatalog(), ""); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("stale replica apply=%v", err)
	}
	if _, err := s.Apply(t.Context(), c, ""); err != nil {
		t.Fatalf("idempotent retry=%v", err)
	}
}

func TestReenabledServicePreservesOldRetirementGenerations(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "old-a")
	acquire(t, s, tenantB, svc, "old-b")
	c.Revision = 2
	c.Description = "remove service"
	c.Services = []Service{other}
	apply(t, s, c)
	pending, err := retiredDependencies(t, s)
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending=%+v err=%v", pending, err)
	}
	if pending[0].GenerationID != pending[1].GenerationID {
		t.Fatal("one deployment service acquired separate tenant generations")
	}
	c.Revision = 3
	c.Description = "re-enable"
	c.Services = []Service{svc, other}
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "new-a")
	acquire(t, s, tenantB, svc, "new-b")
	pending, err = retiredDependencies(t, s)
	if err != nil || len(pending) != 2 {
		t.Fatalf("new generation included in old retirement: %+v err=%v", pending, err)
	}
	for _, p := range pending {
		if p.WorkflowID != "old-a" && p.WorkflowID != "old-b" {
			t.Fatalf("new consumer included in old retirement: %+v", p)
		}
	}
}

func TestAdmissionRacingRetirementCannotEscapeIndex(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	var successes atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 30 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			err := s.Acquire(t.Context(), tenantA, svc, execution(string(rune('a'+i))))
			if err == nil {
				successes.Add(1)
			} else if !errors.Is(err, ErrUnavailable) {
				t.Errorf("acquire=%v", err)
			}
		}(i)
	}
	close(start)
	c.Revision = 2
	c.Description = "retire"
	c.Services = nil
	apply(t, s, c)
	wg.Wait()
	pending, err := retiredDependencies(t, s)
	if err != nil || int64(len(pending)) != successes.Load() {
		t.Fatalf("admitted=%d indexed=%d err=%v", successes.Load(), len(pending), err)
	}
}

type fakeTemporal struct {
	TemporalClient
	states     map[string]enums.WorkflowExecutionStatus
	failures   map[string]error
	terminated map[string]string
	described  []Execution
}

func (f *fakeTemporal) DescribeWorkflowExecution(_ context.Context, id, run string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	f.described = append(f.described, Execution{WorkflowID: id, RunID: run})
	if err := f.failures[id]; err != nil {
		return nil, err
	}
	status, ok := f.states[id+"/"+run]
	if !ok {
		status = f.states[id]
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: status}}, nil
}

func (f *fakeTemporal) TerminateWorkflow(_ context.Context, id, run, reason string, _ ...interface{}) error {
	f.terminated[id+"/"+run] = reason
	return nil
}

func TestReconcileRetriesFailuresAndNeverTouchesUnrelatedExecutions(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	for _, id := range []string{"running", "closed", "missing", "retry"} {
		acquire(t, s, tenantA, svc, id)
	}
	acquire(t, s, tenantB, other, "other-tenant")
	if err := s.Acquire(t.Context(), tenantA, svc, Execution{Namespace: "another", WorkflowID: "other-namespace", RunID: "run"}); err != nil {
		t.Fatal(err)
	}
	c.Revision = 2
	c.Description = "service retirement"
	c.Services = []Service{other}
	apply(t, s, c)
	f := &fakeTemporal{states: map[string]enums.WorkflowExecutionStatus{"running": enums.WORKFLOW_EXECUTION_STATUS_RUNNING, "closed": enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, "retry": enums.WORKFLOW_EXECUTION_STATUS_RUNNING, "other-tenant": enums.WORKFLOW_EXECUTION_STATUS_RUNNING}, failures: map[string]error{"missing": serviceerror.NewNotFound("gone"), "retry": serviceerror.NewUnavailable("outage")}, terminated: map[string]string{}}
	n, err := Reconcile(t.Context(), s, f, "test", tenantA)
	if n != 3 || err == nil || len(f.terminated) != 1 {
		t.Fatalf("n=%d err=%v terminated=%v", n, err, f.terminated)
	}
	delete(f.failures, "retry")
	n, err = Reconcile(t.Context(), Store{Pool: s.Pool}, f, "test", tenantA)
	if n != 1 || err != nil || len(f.terminated) != 2 {
		t.Fatalf("retry n=%d err=%v terminated=%v", n, err, f.terminated)
	}
	for key := range f.terminated {
		if key != "running/running-run" && key != "retry/retry-run" {
			t.Fatalf("wrong run terminated: %s", key)
		}
	}
	if n, err := Reconcile(t.Context(), s, f, "test", tenantA); n != 0 || err != nil {
		t.Fatalf("idempotent reconcile=%d %v", n, err)
	}
	if n, _ := s.Outstanding(t.Context(), 2); n != 1 {
		t.Fatalf("other namespace outstanding=%d", n)
	}
}

func TestRemovalGateDoesNotRelyOnReplaySample(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	c.Revision = 2
	c.Description = "remove unused"
	c.Services = nil
	p, err := s.Plan(t.Context(), c)
	if err != nil || p.Acceptance == "" || len(p.Affected) != 0 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	if _, err := s.Apply(t.Context(), c, ""); err == nil {
		t.Fatal("empty replay sample bypassed gate")
	}
}

func TestLoadCatalogContainsOnlyDeploymentServices(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nexus.toml")
	manifest := "revision=1\ndescription=\"initial\"\n[[services]]\nendpoint=\"satellite\"\nname=\"inventory\"\n"
	if err := os.WriteFile(path, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadCatalog(path)
	if err != nil || len(c.Services) != 1 || c.Services[0] != svc {
		t.Fatalf("catalog=%+v err=%v", c, err)
	}
	for _, bad := range []string{
		manifest + "\nunknown=true\n",
		strings.Replace(manifest, "satellite", "", 1),
		manifest + "\n[[tenants]]\nuuid=\"" + tenantA + "\"\nconfig=\"tenant.toml\"\n",
	} {
		if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadCatalog(path); err == nil {
			t.Fatal("invalid or tenant-coupled manifest accepted")
		}
	}
}

func TestConcurrentDeploymentInvalidatesRemovalAcceptance(t *testing.T) {
	s := newStore(t)
	initial := initialCatalog()
	apply(t, s, initial)
	proposed := initialCatalog()
	proposed.Revision = 3
	proposed.Description = "remove"
	proposed.Services = nil
	plan, err := s.Plan(t.Context(), proposed)
	if err != nil {
		t.Fatal(err)
	}
	concurrent := initialCatalog()
	concurrent.Revision = 2
	concurrent.Description = "another release"
	apply(t, s, concurrent)
	if _, err = s.Apply(t.Context(), proposed, plan.Acceptance); err == nil {
		t.Fatal("acceptance of an obsolete plan succeeded")
	}
	acquire(t, s, tenantA, svc, "not-retired")
}

func TestReconcileSettlesClosedRunsBeforeRetirement(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	closed := []enums.WorkflowExecutionStatus{
		enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enums.WORKFLOW_EXECUTION_STATUS_FAILED,
		enums.WORKFLOW_EXECUTION_STATUS_CANCELED,
		enums.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
		enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
	}
	f := &fakeTemporal{
		states:     map[string]enums.WorkflowExecutionStatus{"running": enums.WORKFLOW_EXECUTION_STATUS_RUNNING},
		failures:   map[string]error{"missing": serviceerror.NewNotFound("expired"), "retry": serviceerror.NewUnavailable("outage")},
		terminated: map[string]string{},
	}
	for _, status := range closed {
		id := status.String()
		acquire(t, s, tenantA, svc, id)
		f.states[id] = status
	}
	// A closed run's dependencies on other services must also be settled.
	acquire(t, s, tenantA, other, closed[0].String())
	for _, id := range []string{"running", "missing", "retry", "unknown"} {
		acquire(t, s, tenantA, svc, id)
	}
	if err := s.Acquire(t.Context(), tenantA, svc, Execution{Namespace: "another", WorkflowID: "closed", RunID: "closed-run"}); err != nil {
		t.Fatal(err)
	}
	n, err := Reconcile(t.Context(), s, f, "test", tenantA)
	if n != len(closed)+2 || err == nil || len(f.terminated) != 0 {
		t.Fatalf("cleanup n=%d err=%v terminated=%v", n, err, f.terminated)
	}
	for _, e := range f.described {
		if e.RunID != e.WorkflowID+"-run" {
			t.Fatalf("lookup did not preserve exact run identity: %+v", e)
		}
	}
	// Retirement planning now considers only running or unverified executions.
	c.Revision = 2
	c.Description = "remove after cleanup"
	c.Services = nil
	p, err := s.Plan(t.Context(), c)
	if err != nil || len(p.Affected) != 4 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	for _, e := range p.Affected {
		if e.Namespace == "test" && e.WorkflowID != "running" && e.WorkflowID != "retry" && e.WorkflowID != "unknown" {
			t.Fatalf("closed execution still in removal report: %+v", e)
		}
	}
	delete(f.failures, "retry")
	f.states["retry"] = enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
	f.states["unknown"] = enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
	if n, err := Reconcile(t.Context(), Store{Pool: s.Pool}, f, "test", tenantA); n != 2 || err != nil {
		t.Fatalf("retry cleanup n=%d err=%v", n, err)
	}
	p = apply(t, s, c)
	if len(p.Affected) != 2 {
		t.Fatalf("retirement included settled dependencies: %+v", p)
	}
	if n, err := s.Outstanding(t.Context(), c.Revision); n != 2 || err != nil {
		t.Fatalf("wait includes settled dependencies: %d %v", n, err)
	}
}

func TestReconcileRotatesBatchesAcrossRestartsAndPrioritizesRetirement(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	for _, id := range []string{"a-running", "b-retry", "c-closed", "d-closed"} {
		acquire(t, s, tenantA, svc, id)
	}
	f := &fakeTemporal{
		states: map[string]enums.WorkflowExecutionStatus{
			"a-running": enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			"c-closed":  enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			"d-closed":  enums.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		},
		failures:   map[string]error{"b-retry": serviceerror.NewUnavailable("outage")},
		terminated: map[string]string{},
	}
	if n, err := reconcileBatch(t.Context(), s, f, "test", tenantA, 2); n != 0 || err == nil {
		t.Fatalf("first batch=%d %v", n, err)
	}
	// The persisted check times survive a new controller; running and failed
	// lookups in the first batch must not starve closed runs in the next batch.
	if n, err := reconcileBatch(t.Context(), Store{Pool: s.Pool}, f, "test", tenantA, 2); n != 2 || err != nil {
		t.Fatalf("second batch=%d %v", n, err)
	}
	if len(f.described) != 4 || len(f.terminated) != 0 {
		t.Fatalf("described=%+v terminated=%v", f.described, f.terminated)
	}
	acquire(t, s, tenantA, other, "new-active")
	f.states["new-active"] = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	c.Revision = 2
	c.Description = "retire inventory"
	c.Services = []Service{other}
	apply(t, s, c)
	if n, err := reconcileBatch(t.Context(), s, f, "test", tenantA, 1); n != 1 || err != nil {
		t.Fatalf("retirement batch=%d %v", n, err)
	}
	if len(f.terminated) != 1 || f.terminated["a-running/a-running-run"] == "" {
		t.Fatalf("retirement did not precede unchecked active dependencies: %v", f.terminated)
	}
}

func TestReconcileUsesExactRunWhenWorkflowIDIsReused(t *testing.T) {
	s := newStore(t)
	apply(t, s, initialCatalog())
	for _, run := range []string{"old", "new"} {
		if err := s.Acquire(t.Context(), tenantA, svc, Execution{Namespace: "test", WorkflowID: "same", RunID: run}); err != nil {
			t.Fatal(err)
		}
	}
	f := &fakeTemporal{
		states: map[string]enums.WorkflowExecutionStatus{
			"same/old": enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			"same/new": enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
		terminated: map[string]string{},
	}
	if n, err := Reconcile(t.Context(), s, f, "test", tenantA); n != 1 || err != nil {
		t.Fatalf("cleanup=%d %v", n, err)
	}
	remaining, err := s.pending(t.Context(), "test", tenantA, 10)
	if err != nil || len(remaining) != 1 || remaining[0].RunID != "new" || len(f.terminated) != 0 {
		t.Fatalf("remaining=%+v err=%v terminated=%v", remaining, err, f.terminated)
	}
}

func TestUnknownTemporalStatusRemainsPending(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "unknown")
	c.Revision = 2
	c.Description = "retire"
	c.Services = nil
	apply(t, s, c)
	f := &fakeTemporal{states: map[string]enums.WorkflowExecutionStatus{}, failures: map[string]error{}, terminated: map[string]string{}}
	if n, err := Reconcile(t.Context(), s, f, "test", tenantA); n != 0 || err == nil {
		t.Fatalf("unknown status settled: %d %v", n, err)
	}
	if n, _ := s.Outstanding(t.Context(), 2); n != 1 {
		t.Fatalf("pending=%d", n)
	}
}

func TestReconcilePausedRunRequiresRetirementBeforeTermination(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "paused")
	f := &fakeTemporal{
		states:     map[string]enums.WorkflowExecutionStatus{"paused": enums.WORKFLOW_EXECUTION_STATUS_PAUSED},
		terminated: map[string]string{},
	}
	if n, err := Reconcile(t.Context(), s, f, "test", tenantA); n != 0 || err != nil || len(f.terminated) != 0 {
		t.Fatalf("paused run before retirement: settled=%d err=%v terminated=%v", n, err, f.terminated)
	}
	c.Revision = 2
	c.Description = "retire paused dependency"
	c.Services = nil
	plan := apply(t, s, c)
	if len(plan.Affected) != 1 {
		t.Fatalf("paused run missing from retirement plan: %+v", plan)
	}
	if n, err := s.Outstanding(t.Context(), 2); n != 1 || err != nil {
		t.Fatalf("paused run outstanding=%d err=%v", n, err)
	}
	if n, err := Reconcile(t.Context(), s, f, "test", tenantA); n != 1 || err != nil || f.terminated["paused/paused-run"] == "" {
		t.Fatalf("paused run after retirement: settled=%d err=%v terminated=%v", n, err, f.terminated)
	}
	if n, err := s.Outstanding(t.Context(), 2); n != 0 || err != nil {
		t.Fatalf("retired paused run outstanding=%d err=%v", n, err)
	}
}

// retiredDependencies inspects the retirement records directly, including tenants
// that no longer participate in maintenance.
func retiredDependencies(t *testing.T, s Store) ([]Pending, error) {
	t.Helper()
	rows, err := s.Pool.Query(t.Context(), `SELECT d.generation_id,d.namespace,d.workflow_id,d.run_id,g.retired_reason
FROM nexus_dependencies d JOIN nexus_service_generations g ON g.id=d.generation_id
WHERE NOT d.settled AND g.retired_reason IS NOT NULL AND d.namespace='test'
ORDER BY d.workflow_id,d.run_id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Pending, error) {
		var p Pending
		err := r.Scan(&p.GenerationID, &p.Namespace, &p.WorkflowID, &p.RunID, &p.Reason)
		return p, err
	})
}
