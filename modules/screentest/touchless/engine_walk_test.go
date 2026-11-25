// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the fleet walk's role-occupancy scan
package touchless

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// vocabulary tripwire, scan side: the occupant split meets every role class
// deliberately — testing roles apart, both failure classes and graduation
// targets marked handoffs (their occupants belong to their owner) — and a
// class the switch does not know is refused, never silently bucketed
func TestScanRoleOccupantsMeetsEveryRoleClass(t *testing.T) {
	// each class's deliberate destination in the split; a listed class with
	// no entry here reddens the tripwire by name
	handoffByClass := map[roleClass]bool{
		roleClassTesting:          false,
		roleClassAwaitedFailure:   true,
		roleClassUnhealthyFailure: true,
		roleClassGraduationTarget: true,
	}
	roles := map[string]role{"screening": {class: roleClassTesting}}
	members := map[string][]string{"screening": {"n-given"}}
	for _, class := range allRoleClasses {
		if _, asserted := handoffByClass[class]; !asserted {
			t.Fatalf("class %s has no asserted destination in the occupant split; declare its bucket here", class)
		}
		record := role{class: class}
		if class == roleClassAwaitedFailure {
			record.wait = time.Hour
		}
		roles["role-"+string(class)] = record
		members["role-"+string(class)] = []string{"n-" + string(class)}
	}
	spec := &pipelineSpec{Name: "e2e", roles: roles}
	roleByHostname, handoffByHostname, err := scanRoleOccupants(spec, "screening", members)
	if err != nil {
		t.Fatalf("scanRoleOccupants: %v", err)
	}
	if _, scanned := roleByHostname["n-given"]; scanned {
		t.Errorf("occupants = %v, want the given role's occupant excluded", roleByHostname)
	}
	for _, class := range allRoleClasses {
		hostname := "n-" + string(class)
		if got := roleByHostname[hostname]; got != "role-"+string(class) {
			t.Errorf("class %s: occupant scanned as %q, want role %q", class, got, "role-"+string(class))
		}
		if handoffByHostname[hostname] != handoffByClass[class] {
			t.Errorf("class %s: handoff = %v, want %v", class, handoffByHostname[hostname], handoffByClass[class])
		}
	}
	spec.roles["limbo"] = role{class: "renamed"}
	if _, _, err := scanRoleOccupants(spec, "screening", members); err == nil || !strings.Contains(err.Error(), `"limbo"`) {
		t.Errorf("err = %v, want the unknown class refused by name", err)
	}
}

// the walk's supersession rule: owed is the successor of the furthest settled
// pass, so a later pass carries a node past an earlier phase's exhaustion —
// the operator lever behind a tagged manual launch of the next phase
func TestOwedPhaseSupersession(t *testing.T) {
	tests := []struct {
		name            string
		statuses        map[string]nodeTestStatus
		wantPhase       pipeline.PhaseType
		wantDisposition disposition
		wantGraduated   bool
		wantRunning     bool
	}{
		{
			name: "later pass supersedes earlier exhaustion",
			statuses: map[string]nodeTestStatus{
				"st/snst": {LatestEvent: EventFailed, NumberOfRuns: 2},
				"st/mnst": {LatestEvent: EventPassed, NumberOfRuns: 1},
			},
			wantPhase: "WLST", wantDisposition: dispositionFirstLaunch,
		},
		{
			name: "terminal pass graduates past a dead middle phase",
			statuses: map[string]nodeTestStatus{
				"st/mnst": {LatestEvent: EventFailed, NumberOfRuns: 2},
				"st/wlst": {LatestEvent: EventPassed, NumberOfRuns: 1},
			},
			wantGraduated: true,
		},
		{
			name: "unsuperseded exhaustion is still owed where it settled",
			statuses: map[string]nodeTestStatus{
				"st/snst": {LatestEvent: EventPassed, NumberOfRuns: 1},
				"st/mnst": {LatestEvent: EventFailed, NumberOfRuns: 2},
			},
			wantPhase: "MNST", wantDisposition: dispositionSettledExhausted,
		},
		{
			name: "no pass anywhere owes the entry phase",
			statuses: map[string]nodeTestStatus{
				"st/snst": {LatestEvent: EventUnknown, NumberOfRuns: 1},
			},
			wantPhase: "SNST", wantDisposition: dispositionRelaunch,
		},
		{
			name: "a run behind the owed phase still reads as running anywhere",
			statuses: map[string]nodeTestStatus{
				"st/snst": {LatestEvent: EventRunning, NumberOfRuns: 1},
				"st/mnst": {LatestEvent: EventPassed, NumberOfRuns: 1},
			},
			wantPhase: "WLST", wantDisposition: dispositionFirstLaunch, wantRunning: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := newFakeCluster()
			for test, status := range tt.statuses {
				cluster.withTestStatus(test, "d-n1", status)
			}
			cluster.nodeIDs["n1"] = "d-n1"
			module := New(cluster.deps())
			spec, err := module.resolveSpec(engineThreePhaseDict())
			if err != nil {
				t.Fatalf("resolveSpec: %v", err)
			}
			owed := walkedOne(t, module, mustTick(t, module, spec), NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"})
			if owed.Graduated != tt.wantGraduated {
				t.Fatalf("graduated = %v, want %v", owed.Graduated, tt.wantGraduated)
			}
			if !tt.wantGraduated && (owed.Phase.Name != tt.wantPhase || owed.Snapshot.Disposition != tt.wantDisposition) {
				t.Errorf("owed = %s/%s, want %s/%s", owed.Phase.Name, owed.Snapshot.Disposition, tt.wantPhase, tt.wantDisposition)
			}
			if owed.RunningAnywhere != tt.wantRunning {
				t.Errorf("running anywhere = %v, want %v", owed.RunningAnywhere, tt.wantRunning)
			}
		})
	}
}

// a node's own settlement at a phase carries it past that phase too; only a
// later phase's settlement passes it on, or every pass would leave its own
// cohort the tick it settles
func TestPassedOnExcludesTheNodesOwnSettlement(t *testing.T) {
	module := New(newFakeCluster().deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase := func(name pipeline.PhaseType) phaseSpec {
		found, err := spec.phaseByName(name)
		if err != nil {
			t.Fatalf("phaseByName: %v", err)
		}
		return found
	}
	fresh := nodePhaseSnapshot{Disposition: dispositionFirstLaunch}
	walked := map[string]owedWork{
		"passedSNST": {Phase: phase("MNST"), Snapshot: fresh},
		"passedMNST": {Phase: phase("WLST"), Snapshot: fresh},
		"graduated":  {Graduated: true},
	}
	for _, tt := range []struct {
		phase pipeline.PhaseType
		want  map[string]bool
	}{
		{"SNST", map[string]bool{"passedSNST": false, "passedMNST": true, "graduated": true}},
		{"MNST", map[string]bool{"passedSNST": false, "passedMNST": false, "graduated": true}},
		{"WLST", map[string]bool{"passedSNST": false, "passedMNST": false, "graduated": false}},
	} {
		judged := phase(tt.phase)
		for hostname, want := range tt.want {
			member := memberFacts{Walk: walked[hostname], Located: &role{name: judged.Role}}
			if got := member.passedOn(spec, judged); got != want {
				t.Errorf("passed with group at %s for %s = %v, want %v", tt.phase, hostname, got, want)
			}
		}
	}
}

// the credit arm of the walk: a credited settlement advances the node the way
// a pass does — it owes the successor, and a terminal credit graduates
func TestOwedPhaseCreditedSettlement(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	tests := []struct {
		name            string
		statuses        map[string]nodeTestStatus
		remediation     map[string]remediationEvents
		wantPhase       pipeline.PhaseType
		wantDisposition disposition
		wantGraduated   bool
	}{
		{
			name: "credited entry phase owes its successor",
			statuses: map[string]nodeTestStatus{
				"st/snst": {LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 2},
			},
			remediation: map[string]remediationEvents{"n1": {ExitedAt: failedAt.Add(time.Hour)}},
			wantPhase:   "MNST", wantDisposition: dispositionFirstLaunch,
		},
		{
			name: "an uncredited exhaustion is still owed where it settled",
			statuses: map[string]nodeTestStatus{
				"st/snst": {LatestEvent: EventFailed, NumberOfRuns: 2},
			},
			wantPhase: "SNST", wantDisposition: dispositionSettledExhausted,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := newFakeCluster()
			for test, status := range tt.statuses {
				cluster.withTestStatus(test, "d-n1", status)
			}
			cluster.remediationByHostname = tt.remediation
			cluster.nodeIDs["n1"] = "d-n1"
			module := New(cluster.deps())
			spec, err := module.resolveSpec(engineCreditDict())
			if err != nil {
				t.Fatalf("resolveSpec: %v", err)
			}
			owed := walkedOne(t, module, mustTick(t, module, spec), NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"})
			if owed.Graduated != tt.wantGraduated {
				t.Fatalf("graduated = %v, want %v", owed.Graduated, tt.wantGraduated)
			}
			if !tt.wantGraduated && (owed.Phase.Name != tt.wantPhase || owed.Snapshot.Disposition != tt.wantDisposition) {
				t.Errorf("owed = %s/%s, want %s/%s", owed.Phase.Name, owed.Snapshot.Disposition, tt.wantPhase, tt.wantDisposition)
			}
		})
	}
}

// The tick re-derives owed work from effective evidence. Drive the same compact
// status read over real pre-reset passes so a stale downstream pass would
// visibly carry the host past the requested phase.
func TestNextTickAfterPhaseRestart(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenant := uuid.New()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.String())
	scope := liveScope(t).Scope()
	at := time.Now().UTC().Truncate(time.Microsecond)
	raw := engineThreePhaseDict()
	for i, test := range []string{"screen_test_snst", "screen_test_mnst", "screen_test_wlst"} {
		_, err := pool.Exec(ctx, `INSERT INTO screentest_runs
			(tenant_uuid,workflow_id,run_id,script_name,entrypoint_name,node_selection,max_parallel_tests,requested_by,created_at,updated_at)
			VALUES ($1,$2,$2,'st',$2,'{}',1,'tester',$3,$3)`, tenant, test, at)
		if err != nil {
			t.Fatal(err)
		}
		_, err = pool.Exec(ctx, `INSERT INTO screentest_history
			(tenant_uuid,occurred_at,orchestration_id,phase_number,group_id,datacenter_node_id,entity_type,test_kind,event_type,workflow_id,run_id)
			VALUES ($1,$2,$3,1,'g','d1','group',$4,'PASSED',$4,$4)`, tenant, at, i+1, test)
		if err != nil {
			t.Fatal(err)
		}
	}
	owed := func() owedWork {
		t.Helper()
		cluster := newFakeCluster()
		cluster.nodeIDs["h1"] = "d1"
		for _, name := range []string{"snst", "mnst", "wlst"} {
			statuses, err := history.GetScreenTestStatusesByDatacenterNodeIDs(ctx, pool, "st", "screen_test_"+name, []string{"d1"}, nil, 0, true, scope.ScriptName, scope.EntrypointName, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			if status := statuses["d1"]; status != nil {
				cluster.withTestStatus("st/"+name, "d1", nodeTestStatus{LatestEvent: status.EventType, NumberOfRuns: status.NumberOfRuns})
			}
		}
		module := New(cluster.deps())
		spec, err := module.resolveSpec(raw)
		if err != nil {
			t.Fatal(err)
		}
		return walkedOne(t, module, mustTick(t, module, spec), NodeRef{Hostname: "h1", DatacenterNodeID: "d1"})
	}
	if !owed().Graduated {
		t.Fatal("expected host with all passes to have graduated")
	}
	phases, err := ResetPhasesFromSpec(raw, "MNST")
	if err != nil {
		t.Fatal(err)
	}
	err = pipeline.ResetDomainToPhase(ctx, pool, pipeline.ResetDomainToPhaseArgs{Definition: pipeline.PhaseResetDefinition{Scope: scope, Phases: phases}, DomainName: "d", CreatedBy: "operator", ResetAt: at.Add(time.Second), DatacenterNodeIDs: []string{"d1"}, DatacenterNodeHostnames: map[string]string{"d1": "h1"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := owed(); got.Graduated || got.Phase.Name != "MNST" || got.Snapshot.Disposition != dispositionFirstLaunch {
		t.Fatalf("after reset: graduated=%v, owed=%s, disposition=%v", got.Graduated, got.Phase.Name, got.Snapshot.Disposition)
	}
}
