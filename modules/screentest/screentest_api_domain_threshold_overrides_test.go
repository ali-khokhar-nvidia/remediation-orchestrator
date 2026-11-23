// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline/pipelinetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

func decodeRevokeDomainThresholdOverrideConflict(t *testing.T, rec *httptest.ResponseRecorder) revokeDomainThresholdOverrideConflictResponse {
	t.Helper()
	var response revokeDomainThresholdOverrideConflictResponse
	if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
		t.Fatalf("decode revoke conflict: %v", err)
	}
	return response
}

type thresholdOverrideRecordingAuthorizer struct {
	scopes []string
}

// Authorize records the scope before denying access so the test can verify the
// handler's required permission.
func (a *thresholdOverrideRecordingAuthorizer) Authorize(_ context.Context, scope string) error {
	a.scopes = append(a.scopes, scope)
	return &authz.ForbiddenError{Scope: scope}
}

// IsEnforced keeps middleware authorization enabled for this test authorizer.
func (a *thresholdOverrideRecordingAuthorizer) IsEnforced() bool {
	return true
}

func TestHandleCreateDomainThresholdOverride(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	domainBlock := topology.NewBlock(0, "dom1", "", []string{"n1", "n2"})
	domainBlock.DomainName = "dom1"
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseSNST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseWLST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	module := &Module{
		logger: slogt.New(t),
		pool:   pool,
		topologyProvider: &mockTopologyProvider{
			topology: &topology.Topology{Blocks: []*topology.Block{domainBlock}},
		},
	}

	// SNST too: any phase in the spec may take an override
	body := `{"domain":"dom1","phases":["SNST","MNST","MRST","WLST"],"min_nodes":1,"override_reason":"approved reduced cohort"}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides", bytes.NewBufferString(body)).WithContext(ctx)
	rec := httptest.NewRecorder()
	module.handleCreateDomainThresholdOverride(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}

	active, err := pipeline.GetActivePipelineDomainThresholdOverrides(ctx, pool, pipeline.GetActivePipelineDomainThresholdOverridesArgs{
		Scope: pipeline.TouchlessPipelineScope(),
	})
	if err != nil {
		t.Fatalf("get active overrides: %v", err)
	}
	if len(active.Overrides) != 4 {
		t.Fatalf("active overrides = %+v, want four", active.Overrides)
	}
}

// A lowercase phase in the request body must be normalized before the allowlist
// check runs, or it's rejected with a message that reads like a policy rejection
// instead of a case mismatch.
func TestHandleCreateDomainThresholdOverrideNormalizesPhaseCase(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	domainBlock := topology.NewBlock(0, "dom1", "", []string{"n1", "n2"})
	domainBlock.DomainName = "dom1"
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	module := &Module{
		logger: slogt.New(t),
		pool:   pool,
		topologyProvider: &mockTopologyProvider{
			topology: &topology.Topology{Blocks: []*topology.Block{domainBlock}},
		},
	}

	body := `{"domain":"dom1","phases":["mnst"," Mrst "],"min_nodes":1,"override_reason":"lowercase phase check"}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides", bytes.NewBufferString(body)).WithContext(ctx)
	rec := httptest.NewRecorder()
	module.handleCreateDomainThresholdOverride(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}

	active, err := pipeline.GetActivePipelineDomainThresholdOverrides(ctx, pool, pipeline.GetActivePipelineDomainThresholdOverridesArgs{
		Scope: pipeline.TouchlessPipelineScope(),
	})
	if err != nil {
		t.Fatalf("get active overrides: %v", err)
	}
	if len(active.Overrides) != 2 {
		t.Fatalf("active overrides = %+v, want two", active.Overrides)
	}
	gotPhases := map[pipeline.PhaseType]bool{}
	for _, override := range active.Overrides {
		gotPhases[override.Phase] = true
	}
	if !gotPhases[pipeline.PhaseMNST] || !gotPhases[pipeline.PhaseMRST] {
		t.Fatalf("active phases = %+v, want MNST and MRST", gotPhases)
	}
}

func TestDomainThresholdOverridePipelineIsolation(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID},
	})
	block := topology.NewBlock(0, "domain-a", "", []string{"node-a", "node-b"})
	block.DomainName = "domain-a"
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseWLST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineSpecScope(), pipeline.E2ETouchlessSpecPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseWLST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	module := &Module{logger: slogt.New(t), pool: pool, topologyProvider: &mockTopologyProvider{
		topology: &topology.Topology{Blocks: []*topology.Block{block}},
	}}
	for _, query := range []string{"", "?pipeline=touchless-spec-testing"} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides"+query,
			strings.NewReader(`{"domain":"domain-a","phases":["WLST"],"min_nodes":1}`)).WithContext(ctx)
		rec := httptest.NewRecorder()
		module.handleCreateDomainThresholdOverride(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create %q: %d %s", query, rec.Code, rec.Body.String())
		}
	}
	mainScope := pipeline.TouchlessPipelineScope()
	specScope := pipeline.TouchlessPipelineSpecScope()
	getActive := func(scope pipeline.PipelineScope) []pipeline.PipelineDomainThresholdOverride {
		t.Helper()
		result, err := pipeline.GetActivePipelineDomainThresholdOverrides(ctx, pool, pipeline.GetActivePipelineDomainThresholdOverridesArgs{Scope: scope})
		if err != nil {
			t.Fatal(err)
		}
		return result.Overrides
	}
	mainOverrides, specOverrides := getActive(mainScope), getActive(specScope)
	if len(mainOverrides) != 1 || len(specOverrides) != 1 || mainOverrides[0].ID == specOverrides[0].ID {
		t.Fatalf("overrides must coexist: main=%+v spec=%+v", mainOverrides, specOverrides)
	}
	for _, tt := range []struct {
		pipelineID string
		wantStatus int
	}{
		{"touchless", http.StatusNotFound},
		{"none", http.StatusBadRequest},
		{"unknown", http.StatusBadRequest},
		{"touchless-spec-testing", http.StatusNoContent},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides/1/revoke?pipeline="+tt.pipelineID, nil).WithContext(ctx)
		req.SetPathValue("overrideID", fmt.Sprint(specOverrides[0].ID))
		rec := httptest.NewRecorder()
		module.handleRevokeDomainThresholdOverride(rec, req)
		if rec.Code != tt.wantStatus {
			t.Fatalf("revoke spec as %s: %d %s, want %d", tt.pipelineID, rec.Code, rec.Body.String(), tt.wantStatus)
		}
	}
	if len(getActive(mainScope)) != 1 || len(getActive(specScope)) != 0 {
		t.Fatal("revoking spec must leave the main override active")
	}
	for _, id := range []string{"none", "unknown"} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides?pipeline="+id,
			strings.NewReader(`{"domain":"domain-a","phases":["WLST"],"min_nodes":1}`)).WithContext(ctx)
		rec := httptest.NewRecorder()
		module.handleCreateDomainThresholdOverride(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("create as %s: %d, want 400", id, rec.Code)
		}
	}
}

func TestHandleCreateDomainThresholdOverrideRejectsInvalidRequest(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	domainBlock := topology.NewBlock(0, "dom1", "", []string{"n1"})
	domainBlock.DomainName = "dom1"
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	module := &Module{
		logger: slogt.New(t),
		pool:   pool,
		topologyProvider: &mockTopologyProvider{
			topology: &topology.Topology{Blocks: []*topology.Block{domainBlock}},
		},
	}

	tests := []struct {
		name       string
		body       string
		wantStatus int
		wantBody   string
	}{
		{name: "unknown domain", body: `{"domain":"missing","phases":["MRST"],"min_nodes":1}`, wantStatus: http.StatusNotFound, wantBody: "unknown domain"},
		{name: "missing phase", body: `{"domain":"dom1","min_nodes":1}`, wantStatus: http.StatusBadRequest, wantBody: "phases are required"},
		{name: "NONE phase", body: `{"domain":"dom1","phases":["NONE"],"min_nodes":1}`, wantStatus: http.StatusBadRequest, wantBody: `phase "NONE" is not a launch phase`},
		{name: "unknown phase", body: `{"domain":"dom1","phases":["UNKNOWN"],"min_nodes":1}`, wantStatus: http.StatusBadRequest, wantBody: `phase "UNKNOWN" is not in pipeline`},
		{name: "duplicate phase", body: `{"domain":"dom1","phases":["MNST","MNST"],"min_nodes":1}`, wantStatus: http.StatusBadRequest, wantBody: `phase "MNST" is duplicated`},
		{name: "non-positive minimum", body: `{"domain":"dom1","phases":["MRST"],"min_nodes":0}`, wantStatus: http.StatusBadRequest, wantBody: "min_nodes must be greater than 0"},
		{name: "minimum exceeds domain size", body: `{"domain":"dom1","phases":["MRST"],"min_nodes":2}`, wantStatus: http.StatusBadRequest, wantBody: "min_nodes cannot exceed"},
		{name: "unknown field", body: `{"domain":"dom1","phases":["MRST"],"min_nodes":1,"unexpected":true}`, wantStatus: http.StatusBadRequest, wantBody: "invalid request body"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides", strings.NewReader(tt.body)).WithContext(ctx)
			rec := httptest.NewRecorder()
			module.handleCreateDomainThresholdOverride(rec, req)
			if rec.Code != tt.wantStatus || !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Errorf("response = %d %q, want %d containing %q", rec.Code, rec.Body.String(), tt.wantStatus, tt.wantBody)
			}
		})
	}
}

func TestHandleRevokeDomainThresholdOverride(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID},
	})
	ctx = token.ContextWithClaims(ctx, &token.Claims{Email: "reviewer@example.com"})
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	module := &Module{logger: slogt.New(t), pool: pool}

	created, err := pipeline.CreatePipelineDomainThresholdOverride(ctx, pool, "creator@example.com", pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:          pipeline.TouchlessPipelineScope(),
		DomainName:     "dom1",
		Phases:         []pipeline.PhaseType{pipeline.PhaseMNST, pipeline.PhaseMRST},
		MinNodes:       1,
		OverrideReason: "approved reduced cohort",
		CreatedAt:      time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create threshold overrides: %v", err)
	}
	overrideID := created.Overrides[0].ID

	endpoint := fmt.Sprintf("/api/v1/screen-test/domain-threshold-overrides/%d/revoke", overrideID)
	req := httptest.NewRequest(http.MethodPost, endpoint, nil).WithContext(ctx)
	req.SetPathValue("overrideID", fmt.Sprintf("%d", overrideID))
	rec := httptest.NewRecorder()
	module.handleRevokeDomainThresholdOverride(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}

	active, err := pipeline.GetActivePipelineDomainThresholdOverrides(ctx, pool, pipeline.GetActivePipelineDomainThresholdOverridesArgs{
		Scope: pipeline.TouchlessPipelineScope(),
	})
	if err != nil {
		t.Fatalf("get active overrides: %v", err)
	}
	if len(active.Overrides) != 1 || active.Overrides[0].ID == overrideID {
		t.Fatalf("active overrides = %+v, want only the other phase", active.Overrides)
	}

	var invalidatedAt *time.Time
	var invalidatedReason string
	if err := pool.QueryRow(ctx, `
		SELECT invalidated_at, invalidated_reason
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE tenant_uuid = $1 AND id = $2
	`, tenant.DefaultTenantUUID, overrideID).Scan(&invalidatedAt, &invalidatedReason); err != nil {
		t.Fatalf("read revoked override: %v", err)
	}
	if invalidatedAt == nil || invalidatedReason != "revoked by reviewer@example.com" {
		t.Errorf("revocation audit = (%v, %q)", invalidatedAt, invalidatedReason)
	}

	repeatedRec := httptest.NewRecorder()
	module.handleRevokeDomainThresholdOverride(repeatedRec, req)
	if repeatedRec.Code != http.StatusConflict {
		t.Fatalf("repeated revoke response = %d %q, want 409", repeatedRec.Code, repeatedRec.Body.String())
	}
	response := decodeRevokeDomainThresholdOverrideConflict(t, repeatedRec)
	if response.State != domainThresholdOverrideTerminalStateInvalidated || response.InvalidatedReason != "revoked by reviewer@example.com" {
		t.Errorf("repeated revoke conflict = %+v", response)
	}
}

// an unregistered scope is the caller's mistake, so revoke answers it as the
// create handler does rather than as a server fault
func TestHandleRevokeDomainThresholdOverrideRejectsUnregisteredScope(t *testing.T) {
	t.Parallel()
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID},
	})
	module := &Module{logger: slogt.New(t), pool: dbtest.NewMaestroTestDB(t)}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides/1/revoke", nil).WithContext(ctx)
	req.SetPathValue("overrideID", "1")
	rec := httptest.NewRecorder()
	module.handleRevokeDomainThresholdOverride(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "unregistered pipeline scope") {
		t.Errorf("response = %d %q, want 400 naming the unregistered scope", rec.Code, rec.Body.String())
	}
}

func TestHandleRevokeDomainThresholdOverrideRejectsInvalidID(t *testing.T) {
	module := &Module{logger: slogt.New(t), pool: dbtest.NewMaestroTestDB(t)}
	for _, overrideID := range []string{"not-a-number", "0"} {
		t.Run(overrideID, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides/revoke", nil)
			req.SetPathValue("overrideID", overrideID)
			rec := httptest.NewRecorder()
			module.handleRevokeDomainThresholdOverride(rec, req)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "override ID must be positive") {
				t.Errorf("response = %d %q, want 400 invalid ID", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestDomainThresholdOverrideRevokeRouteRequiresManageScope(t *testing.T) {
	mux := http.NewServeMux()
	authorizer := &thresholdOverrideRecordingAuthorizer{}
	module := &Module{}
	module.RegisterAuthorizedRoutes(authz.NewAuthorizedMux(router.WithRouteTags(mux), authorizer))

	req := httptest.NewRequest(http.MethodPost, "/api/v1/screen-test/domain-threshold-overrides/42/revoke", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
	if len(authorizer.scopes) != 1 || authorizer.scopes[0] != ScopeScreentestManage {
		t.Fatalf("authorized scopes = %v, want [%q]", authorizer.scopes, ScopeScreentestManage)
	}
}
