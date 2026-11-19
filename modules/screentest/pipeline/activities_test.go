// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// The batch activity resolves hostnames through the injected resolver: hostnames the resolver
// cannot place are skipped — nothing written — while every resolved node still lands, and the
// stored rows carry the resolved datacenter node IDs.
func TestActivitiesBatchApplyNodeTransitionResolvesAndSkips(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "activity-batch")

	var resolverCalls int
	resolver := func(_ context.Context, hostnames []string) (map[string]string, error) {
		resolverCalls++
		// dcn-act-unknown-host deliberately absent.
		return map[string]string{
			"dcn-act-1-host": "dcn-act-1",
			"dcn-act-2-host": "dcn-act-2",
		}, nil
	}
	acts := NewActivities(pool, nil, resolver)

	nodes := make([]BatchNodeTransitionNode, 0, 3)
	for _, nodeID := range []string{"dcn-act-1", "dcn-act-2", "dcn-act-unknown"} {
		nodes = append(nodes, BatchNodeTransitionNode{Hostname: nodeID + "-host"})
	}

	res, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		Nodes:      nodes,
	})
	if err != nil {
		t.Fatalf("BatchApplyNodeTransition: %v", err)
	}
	if resolverCalls != 1 {
		t.Fatalf("resolver calls = %d, want 1", resolverCalls)
	}
	if len(res.SkippedHostnames) != 1 || res.SkippedHostnames[0] != "dcn-act-unknown-host" {
		t.Fatalf("skipped = %v, want exactly dcn-act-unknown-host", res.SkippedHostnames)
	}
	if len(res.FailedNodes) != 0 {
		t.Fatalf("failed = %v, want none", res.FailedNodes)
	}
	if len(res.Transitions) != 2 {
		t.Fatalf("transitions = %d, want 2", len(res.Transitions))
	}
	for i, wantNodeID := range []string{"dcn-act-1", "dcn-act-2"} {
		if res.Transitions[i].DatacenterNodeID != wantNodeID {
			t.Errorf("transitions[%d].DatacenterNodeID = %s, want %s", i, res.Transitions[i].DatacenterNodeID, wantNodeID)
		}
	}
	if got := countTransitions(t, ctx, pool, run.ID, "dcn-act-unknown"); got != 0 {
		t.Errorf("dcn-act-unknown transition count = %d, want 0", got)
	}
}

// An entry without a hostname cannot be resolved, so the whole batch is rejected before any
// resolution or write happens — caller error, not a partial outcome.
func TestActivitiesBatchApplyNodeTransitionRejectsMissingHostname(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "activity-no-hostname")

	resolver := func(_ context.Context, _ []string) (map[string]string, error) {
		t.Fatal("resolver must not be called for a rejected batch")
		return nil, nil
	}
	acts := NewActivities(pool, nil, resolver)

	_, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		Nodes:      []BatchNodeTransitionNode{{Hostname: ""}},
	})
	if err == nil {
		t.Fatal("BatchApplyNodeTransition returned nil error for a missing hostname, want rejection")
	}
	assertNonRetryable(t, err)
}

// Duplicate hostnames and invalid enums are caller mistakes; retrying cannot fix them, so the
// error must be non-retryable.
func TestActivitiesBatchApplyNodeTransitionRejectsDuplicateHostname(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "activity-duplicate")

	resolver := func(_ context.Context, _ []string) (map[string]string, error) {
		t.Fatal("resolver must not be called for a rejected batch")
		return nil, nil
	}
	acts := NewActivities(pool, nil, resolver)

	_, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		Nodes: []BatchNodeTransitionNode{
			{Hostname: "dcn-dup-host"},
			{Hostname: "dcn-dup-host"},
		},
	})
	if err == nil {
		t.Fatal("BatchApplyNodeTransition returned nil error for a duplicate hostname, want rejection")
	}
	assertNonRetryable(t, err)
}

// An unknown pipeline_run_id must stay non-retryable on every activity that
// resolves a pipeline scope, not only on the batch path.
func TestActivitiesApplyNodeTransitionRejectsUnknownPipelineRunID(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	acts := NewActivities(pool, nil, nil)

	const unknownRunID = int64(999999998)
	_, err := acts.ApplyNodeTransition(ctx, ApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(unknownRunID, "dcn-single-unknown-run", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("dcn-single-unknown-run", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	})
	if err == nil {
		t.Fatal("ApplyNodeTransition returned nil error for an unknown pipeline_run_id, want rejection")
	}
	assertNonRetryable(t, err)
}

// The empty-scope guard is enforced at the store layer here, since this call path
// doesn't expose the resolved scope to its caller the way the batch path does.
func TestActivitiesApplyNodeTransitionRejectsEmptyPipelineScope(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	scriptWorkflowRunID := insertScriptWorkflowRun(t, ctx, pool, tenantUUID, "single-empty-scope")

	var malformedRunID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO screentest_pipeline_runs (tenant_uuid, script_workflow_run_id, script_name, entrypoint_name)
		VALUES (@tenant_uuid, @script_workflow_run_id, '', '')
		RETURNING id
	`, pgx.NamedArgs{
		"tenant_uuid":            tenantUUID,
		"script_workflow_run_id": scriptWorkflowRunID,
	}).Scan(&malformedRunID); err != nil {
		t.Fatalf("insert malformed screentest_pipeline_runs row: %v", err)
	}

	acts := NewActivities(pool, nil, nil)
	_, err := acts.ApplyNodeTransition(ctx, ApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(malformedRunID, "dcn-single-empty-scope", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("dcn-single-empty-scope", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
	})
	if err == nil {
		t.Fatal("ApplyNodeTransition returned nil error for an empty pipeline scope, want rejection")
	}
	if !strings.Contains(err.Error(), "script_name and entrypoint_name are required") {
		t.Fatalf("error = %v, want it to name the missing scope fields", err)
	}
	assertNonRetryable(t, err)
}

// A pipeline_run_id that doesn't exist for this tenant is a caller mistake --
// retrying cannot fix it, so it must stay non-retryable even though it's a DB
// lookup failure, not a validation failure.
func TestActivitiesBatchApplyNodeTransitionRejectsUnknownPipelineRunID(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)

	acts := NewActivities(pool, nil, func(_ context.Context, _ []string) (map[string]string, error) {
		t.Fatal("resolver must not be called for an unresolvable pipeline_run_id")
		return nil, nil
	})

	const unknownRunID = int64(999999999)
	_, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(unknownRunID, "", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		Nodes:      []BatchNodeTransitionNode{{Hostname: "dcn-unknown-run-host"}},
	})
	if err == nil {
		t.Fatal("BatchApplyNodeTransition returned nil error for an unknown pipeline_run_id, want rejection")
	}
	assertNonRetryable(t, err)
}

// A screentest_pipeline_runs row with a blank script_name/entrypoint_name can only
// come from data corruption -- GetOrCreatePipelineRun itself rejects a blank scope,
// so the only way to construct one is to insert directly, simulating an already-bad
// row. It must be rejected explicitly, since phase validation alone would accept it
// silently.
func TestActivitiesBatchApplyNodeTransitionRejectsEmptyPipelineScope(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	scriptWorkflowRunID := insertScriptWorkflowRun(t, ctx, pool, tenantUUID, "empty-scope")

	var malformedRunID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO screentest_pipeline_runs (tenant_uuid, script_workflow_run_id, script_name, entrypoint_name)
		VALUES (@tenant_uuid, @script_workflow_run_id, '', '')
		RETURNING id
	`, pgx.NamedArgs{
		"tenant_uuid":            tenantUUID,
		"script_workflow_run_id": scriptWorkflowRunID,
	}).Scan(&malformedRunID); err != nil {
		t.Fatalf("insert malformed screentest_pipeline_runs row: %v", err)
	}

	acts := NewActivities(pool, nil, func(_ context.Context, _ []string) (map[string]string, error) {
		t.Fatal("resolver must not be called for a malformed pipeline scope")
		return nil, nil
	})

	_, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(malformedRunID, "", NodeTransitionPhaseStarted, PhaseSNST),
		State:      baseStateArgs("", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
		Nodes:      []BatchNodeTransitionNode{{Hostname: "dcn-empty-scope-host"}},
	})
	if err == nil {
		t.Fatal("BatchApplyNodeTransition returned nil error for an empty pipeline scope, want rejection")
	}
	if !strings.Contains(err.Error(), "script_name and entrypoint_name are required") {
		t.Fatalf("error = %v, want it to name the missing scope fields", err)
	}
	assertNonRetryable(t, err)
}

func assertNonRetryable(t *testing.T, err error) {
	t.Helper()
	var applicationErr *temporal.ApplicationError
	if !errors.As(err, &applicationErr) {
		t.Fatalf("error %v is not an ApplicationError", err)
	}
	if !applicationErr.NonRetryable() {
		t.Fatal("validation error is retryable, want non-retryable")
	}
}

// TestActivitiesResetPipelineDomain_CreatedBy verifies how created_by is resolved: a user
// identity on the context always wins, so a caller cannot attribute its reset to someone else,
// and CreatedBy applies only to automated callers that carry no identity. Both reset activities
// resolve attribution through resolveResetCreatedBy, so this covers the test-level reset too.
func TestActivitiesResetPipelineDomain_CreatedBy(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	tenantUUID := "00000000-0000-0000-0000-000000000001"
	acts := NewActivities(pool, nil, nil)

	tests := []struct {
		name          string
		createdBy     string
		ctxIdentity   string
		nodeID        string
		entrypoint    string
		wantCreatedBy string
		wantRejected  bool
	}{
		{
			name:          "context identity wins over explicit created_by",
			createdBy:     "e2e_touchless_reset",
			ctxIdentity:   "some-user",
			nodeID:        "S0000000001",
			entrypoint:    "entrypoint_explicit",
			wantCreatedBy: "some-user",
		},
		{
			name:          "explicit created_by applies without a context identity",
			createdBy:     "e2e_touchless_reset",
			ctxIdentity:   "",
			nodeID:        "S0000000002",
			entrypoint:    "entrypoint_automated",
			wantCreatedBy: "e2e_touchless_reset",
		},
		{
			// created_by is NOT NULL CHECK (created_by <> ''), so an unattributed reset
			// dies on the constraint. Rejecting it up front keeps the activity from
			// retrying a write that can never succeed.
			name:         "no created_by and no context identity is rejected",
			createdBy:    "",
			ctxIdentity:  "",
			nodeID:       "S0000000003",
			entrypoint:   "entrypoint_unattributed",
			wantRejected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenantUUID)
			ctx = identity.WithIdentity(ctx, identity.ForUser(tt.ctxIdentity, ""))

			if _, err := acts.ResetPipelineDomain(ctx, ResetPipelineDomainArgs{
				Scope:             PipelineScope{ScriptName: TouchlessPipelineScriptName, EntrypointName: tt.entrypoint},
				DatacenterNodeIDs: []string{tt.nodeID},
				ResetAt:           time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC),
				CreatedBy:         tt.createdBy,
			}); err != nil {
				if !tt.wantRejected {
					t.Fatalf("ResetPipelineDomain: %v", err)
				}
				assertNonRetryable(t, err)
				return
			} else if tt.wantRejected {
				t.Fatal("ResetPipelineDomain accepted a reset with no attribution, want rejection")
			}

			var gotCreatedBy string
			if err := pool.QueryRow(ctx, `
				SELECT created_by FROM screentest_pipeline_resets
				WHERE tenant_uuid = $1 AND datacenter_node_id = $2`,
				tenantUUID, tt.nodeID).Scan(&gotCreatedBy); err != nil {
				t.Fatalf("query created_by: %v", err)
			}
			if gotCreatedBy != tt.wantCreatedBy {
				t.Errorf("created_by: want %q, got %q", tt.wantCreatedBy, gotCreatedBy)
			}
		})
	}
}

// The activity holds phases to token well-formedness only, like the store: a
// phase the run's current spec no longer lists is an in-flight older run's, and
// a malformed token is still refused before any hostname resolution
func TestActivitiesBatchApplyNodeTransitionAcceptsPhaseOutsideTheCurrentSpec(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	registerTestPipeline(t, ctx, pool, testPipelineScope(), []SpecPhase{{Name: PhaseMNST, ScopeLevel: ScopeLevelDomain}})
	run := createPipelineRun(t, ctx, pool, tenantUUID, "activity-phase-outside-current-spec")

	var resolverCalls int
	resolver := func(_ context.Context, _ []string) (map[string]string, error) {
		resolverCalls++
		return map[string]string{"dcn-act-outside-spec-host": "dcn-act-outside-spec"}, nil
	}
	acts := NewActivities(pool, nil, resolver)

	if _, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhaseStarted, PhaseMRST),
		State:      baseStateArgs("", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
		Nodes:      []BatchNodeTransitionNode{{Hostname: "dcn-act-outside-spec-host"}},
	}); err != nil {
		t.Fatalf("BatchApplyNodeTransition should accept MRST though the current spec lists only MNST: %v", err)
	}

	resolverCalls = 0
	_, err := acts.BatchApplyNodeTransition(ctx, BatchApplyNodeTransitionArgs{
		Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhaseStarted, PhaseType("bad-phase")),
		State:      baseStateArgs("", PhaseMRST, PhaseStatusInProgress, PhaseMRST),
		Nodes:      []BatchNodeTransitionNode{{Hostname: "dcn-act-outside-spec-host"}},
	})
	if err == nil {
		t.Fatal("BatchApplyNodeTransition should refuse a malformed phase token")
	}
	assertNonRetryable(t, err)
	if resolverCalls != 0 {
		t.Errorf("resolver calls = %d, want none for a refused batch", resolverCalls)
	}
}

// Records apply in list order from one resolve and one store call: a node named by two records
// ends on the later record's state with both transitions written in order, and a hostname the
// resolver cannot place is reported on the record that named it
func TestActivitiesApplyTransitionRecordsAppliesRecordsInOrder(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)

	tenantUUID := uuid.New()
	ctx := ctxWithTenant(t, tenantUUID)
	run := createPipelineRun(t, ctx, pool, tenantUUID, "activity-batch-records")

	var resolverCalls int
	resolver := func(_ context.Context, _ []string) (map[string]string, error) {
		resolverCalls++
		return map[string]string{"dcn-rec-a-host": "dcn-rec-a", "dcn-rec-b-host": "dcn-rec-b"}, nil
	}
	acts := NewActivities(pool, nil, resolver)

	res, err := acts.ApplyTransitionRecords(ctx, ApplyTransitionRecordsArgs{Records: []BatchApplyNodeTransitionArgs{
		{
			Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhaseStarted, PhaseSNST),
			State:      baseStateArgs("", PhaseSNST, PhaseStatusInProgress, PhaseSNST),
			Nodes:      []BatchNodeTransitionNode{{Hostname: "dcn-rec-a-host"}, {Hostname: "dcn-rec-b-host"}},
		},
		{
			Transition: baseTransitionArgs(run.ID, "", NodeTransitionPhasePassed, PhaseSNST),
			State:      baseStateArgs("", PhaseSNST, PhaseStatusPassed, PhaseSNST),
			Nodes:      []BatchNodeTransitionNode{{Hostname: "dcn-rec-a-host"}, {Hostname: "dcn-rec-missing-host"}},
		},
	}})
	if err != nil {
		t.Fatalf("ApplyTransitionRecords: %v", err)
	}
	if resolverCalls != 1 {
		t.Errorf("resolver calls = %d, want 1 for every record", resolverCalls)
	}
	if len(res.Records) != 2 {
		t.Fatalf("results = %d, want one per record", len(res.Records))
	}
	if len(res.Records[0].SkippedHostnames) != 0 {
		t.Errorf("record 0 skipped = %v, want none", res.Records[0].SkippedHostnames)
	}
	if len(res.Records[1].SkippedHostnames) != 1 || res.Records[1].SkippedHostnames[0] != "dcn-rec-missing-host" {
		t.Errorf("record 1 skipped = %v, want dcn-rec-missing-host", res.Records[1].SkippedHostnames)
	}

	transitions, err := GetNodeTransitions(ctx, pool, "dcn-rec-a", testPipelineScope())
	if err != nil {
		t.Fatalf("GetNodeTransitions: %v", err)
	}
	if len(transitions) != 2 || transitions[0].TransitionType != NodeTransitionPhaseStarted || transitions[1].TransitionType != NodeTransitionPhasePassed {
		t.Errorf("node a transitions = %+v, want PHASE_STARTED then PHASE_PASSED in list order", transitions)
	}

	for nodeID, want := range map[string]PhaseStatusType{"dcn-rec-a": PhaseStatusPassed, "dcn-rec-b": PhaseStatusInProgress} {
		state, err := GetNodeState(ctx, pool, nodeID, testPipelineScope())
		if err != nil {
			t.Fatalf("GetNodeState(%s): %v", nodeID, err)
		}
		if state.CurrentPhaseStatus != want {
			t.Errorf("%s status = %s, want %s", nodeID, state.CurrentPhaseStatus, want)
		}
	}
}

// No records, or records without nodes, write nothing and need no resolution
func TestActivitiesApplyTransitionRecordsEmptyInputIsANoOp(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	resolver := func(_ context.Context, _ []string) (map[string]string, error) {
		t.Fatal("resolver must not be called when no record names a node")
		return nil, nil
	}
	acts := NewActivities(pool, nil, resolver)
	ctx := ctxWithTenant(t, uuid.New())

	res, err := acts.ApplyTransitionRecords(ctx, ApplyTransitionRecordsArgs{})
	if err != nil || len(res.Records) != 0 {
		t.Errorf("no records: res = %+v, err = %v, want an empty result", res, err)
	}
	res, err = acts.ApplyTransitionRecords(ctx, ApplyTransitionRecordsArgs{Records: []BatchApplyNodeTransitionArgs{{}}})
	if err != nil || len(res.Records) != 1 || len(res.Records[0].FailedNodes) != 0 {
		t.Errorf("node-less record: res = %+v, err = %v, want one empty result", res, err)
	}
}
