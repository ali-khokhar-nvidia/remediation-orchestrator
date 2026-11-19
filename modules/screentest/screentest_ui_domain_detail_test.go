// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline/pipelinetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

// domainDetailPage fetches a domain's detail page through the HTTP handler,
// asserting the response code. The request context must carry an available
// topology or the handler 404s before resolving anything.
func domainDetailPage(t *testing.T, module *Module, domain string, wantStatus int) string {
	return domainDetailPageForView(t, module, domain, "", wantStatus, true)
}

func domainDetailPageWithManagePermission(t *testing.T, module *Module, domain string, wantStatus int, canManage bool) string {
	return domainDetailPageWithQueryAndManagePermission(t, module, domain, "", wantStatus, canManage)
}

func domainDetailPageForView(t *testing.T, module *Module, domain string, view screenTestResultsView, wantStatus int, canManage bool) string {
	rawQuery := ""
	if view != "" {
		rawQuery = screenTestPipelineQueryParam + "=" + url.QueryEscape(string(view))
	}
	return domainDetailPageWithQueryAndManagePermission(t, module, domain, rawQuery, wantStatus, canManage)
}

func domainDetailPageWithQuery(t *testing.T, module *Module, domain, rawQuery string, wantStatus int) string {
	return domainDetailPageWithQueryAndManagePermission(t, module, domain, rawQuery, wantStatus, true)
}

func domainDetailPageWithQueryAndManagePermission(t *testing.T, module *Module, domain, rawQuery string, wantStatus int, canManage bool) string {
	t.Helper()
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	ctx = rbac.ContextWithScopeChecker(ctx, func(_ context.Context, scope string) bool {
		return scope == ScopeScreentestView || canManage && scope == ScopeScreentestManage
	})
	requestURL := "/screen-test/domain/" + url.PathEscape(domain)
	if rawQuery != "" {
		requestURL += "?" + rawQuery
	}
	req := httptest.NewRequest(http.MethodGet, requestURL, nil).WithContext(ctx)
	req.SetPathValue("domain", domain)
	rec := httptest.NewRecorder()
	module.handleDomainDetail(rec, req)
	if rec.Code != wantStatus {
		t.Fatalf("domain detail (%q) status = %d, want %d: %s", domain, rec.Code, wantStatus, rec.Body.String())
	}
	return rec.Body.String()
}

func domainDetailTablePage(t *testing.T, module *Module, domain string, wantStatus int) string {
	t.Helper()
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	ctx = rbac.ContextWithScopeChecker(ctx, func(_ context.Context, scope string) bool {
		return scope == ScopeScreentestView || scope == ScopeScreentestManage
	})
	req := httptest.NewRequest(http.MethodGet, "/screen-test/domain/"+url.PathEscape(domain)+"?page=2&page_size=1", nil).WithContext(ctx)
	req.SetPathValue("domain", domain)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Target", "table-content-screentest-domain-detail-table")
	rec := httptest.NewRecorder()
	module.handleDomainDetail(rec, req)
	if rec.Code != wantStatus {
		t.Fatalf("domain detail table (%q) status = %d, want %d: %s", domain, rec.Code, wantStatus, rec.Body.String())
	}
	return rec.Body.String()
}

func TestTopologyNodesTableDefaultsResultsView(t *testing.T) {
	module := &Module{}
	table, err := module.newTopologyNodesTable(topologyNodesTableOptions{
		ID:       "test-topology-nodes",
		BasePath: "/nodes",
	})
	if err != nil {
		t.Fatalf("newTopologyNodesTable: %v", err)
	}
	body, err := table.RenderWithRequest(httptest.NewRequest(http.MethodGet, "/nodes", nil))
	if err != nil {
		t.Fatalf("RenderWithRequest: %v", err)
	}
	if !strings.Contains(string(body), pipelineStatusHeader) {
		t.Error("default node table is missing the Pipeline Status column")
	}
}

func TestHandleDomainDetail(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})

	now := time.Now().UTC().Truncate(time.Second)
	insert := func(t *testing.T, hostname, testKind, phaseName string, eventType history.EventType, occurredAt time.Time, orchestrationID int64) {
		t.Helper()
		insertMainTestOrchestration(t, pool, ctx, orchestrationID, occurredAt)
		nodeID := "dcn-" + hostname
		rec := &history.ScreenTestHistory{
			OccurredAt:       occurredAt,
			OrchestrationID:  orchestrationID,
			Hostname:         &hostname,
			DatacenterNodeID: &nodeID,
			TestKind:         testKind,
			EventType:        eventType,
			WorkflowID:       "wf-" + testKind,
			RunID:            fmt.Sprintf("touchless-child-%d", orchestrationID),
		}
		if phaseName != "" {
			rec.PhaseName = &phaseName
		}
		if err := history.Insert(ctx, pool, rec); err != nil {
			t.Fatalf("failed to insert history record: %v", err)
		}
	}

	// n1's MNST superseded a failure with a pass under a different kind: the
	// cell must surface both attempts, latest badge with a failure-colored ×2.
	insert(t, "n1", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-4*time.Hour), 1)
	insert(t, "n1", "screen_test_mnst_phase", "", history.EventTypeFailed, now.Add(-2*time.Hour), 2)
	insert(t, "n1", "screen_test_screentest_sequence", "MNST", history.EventTypePassed, now.Add(-1*time.Hour), 3)
	insert(t, "n2", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-3*time.Hour), 4)
	// A newer manual MNST attempt must not enter the pipeline run tooltip.
	manualHostname := "n1"
	manualNodeID := "dcn-" + manualHostname
	if err := history.Insert(ctx, pool, &history.ScreenTestHistory{
		OccurredAt:       now,
		OrchestrationID:  5,
		Hostname:         &manualHostname,
		DatacenterNodeID: &manualNodeID,
		TestKind:         "screen_test_mnst_phase",
		EventType:        history.EventTypeFailed,
		WorkflowID:       "wf-manual",
		RunID:            "manual-run",
	}); err != nil {
		t.Fatalf("failed to insert manual history record: %v", err)
	}

	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "n2", DomainName: "dom1"},
		{NodeName: "fake00001", DomainName: "dom1"},
		{NodeName: "n1", DomainName: "dom1"},
		// Repeated identical membership must still render one node row.
		{NodeName: "n2", DomainName: "dom1"},
		{NodeName: "n3", DomainName: "dom2"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}

	registry := newMockNodeRegistryProvider()
	for _, hostname := range []string{"n1", "n2", "n3"} {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}

	topologyProvider := &mockTopologyProvider{
		hierarchy: hierarchy,
	}
	module := &Module{
		logger:               slogt.New(t),
		pool:                 pool,
		mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider:     topologyProvider,
		nodeRegistryProvider: registry,
	}
	// the overrides below are writes, which need the pipelines registered
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineSpecScope(), pipeline.E2ETouchlessSpecPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseFastInDomain, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	createdOverride, err := pipeline.CreatePipelineDomainThresholdOverride(ctx, pool, "operator@example.com", pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:          pipeline.TouchlessPipelineScope(),
		DomainName:     "dom1",
		Phases:         []pipeline.PhaseType{pipeline.PhaseMRST},
		MinNodes:       1,
		OverrideReason: "approved reduced cohort",
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("create threshold override: %v", err)
	}
	overrideID := createdOverride.Overrides[0].ID
	if _, err := pipeline.CreatePipelineDomainThresholdOverride(ctx, pool, "operator@example.com", pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope: pipeline.TouchlessPipelineSpecScope(), DomainName: "dom1",
		Phases: []pipeline.PhaseType{pipeline.PhaseFastInDomain}, MinNodes: 1,
		OverrideReason: "spec fast cohort", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("lists every run newest-first per node", func(t *testing.T) {
		callsBefore := topologyProvider.hierarchyCalls
		body := domainDetailPage(t, module, "dom1", http.StatusOK)
		if calls := topologyProvider.hierarchyCalls - callsBefore; calls != 1 {
			t.Fatalf("GetTopologyHierarchyCtx() calls = %d, want 1", calls)
		}
		wantContains := []string{
			// The Node column's Href links the whole cell to the node page.
			`href="/screen-test/node/n1"`,
			// The DCN column carries the datacenter node ID on its own.
			`title="Datacenter node ID (the node argument for runbooks/REPL commands)">dcn-n1</span>`,
			`<nve-toggletip id="domain-phase-runs-n1-MNST"`,
			// Latest MNST attempt passed; the earlier failure colors the count.
			`<nve-badge status="finished">passed</nve-badge>`,
			`2 MNST runs</span>`,
			`<span nve-text="body sm medium" style="color: var(--nve-sys-status-failed-color)">×2</span>`,
			`href="/screen-test/node/n2"`,
		}
		for _, want := range wantContains {
			if !strings.Contains(body, want) {
				t.Errorf("page missing %q", want)
			}
		}
		for _, want := range []string{
			`id="topology-detail-tabs"`,
			`value="topology-status"`,
			`>Domain status</nve-tabs-item`,
			`value="threshold-overrides"`,
			`<span>Threshold overrides</span>`,
			`data-threshold-overrides-count`,
			`1 active`,
			`value="action-notifications"`,
			`<span>Action notifications</span>`,
			`data-open-notifications-count`,
			`loading`,
			`data-testid="topology-status-tab-panel"`,
			`data-threshold-overrides-panel`,
			`data-domain-node-count="2"`,
			`data-domain-node-list`,
			`Topology nodes in this domain (2)`,
			`>n1</code>`,
			`>n2</code>`,
			`id="table-screentest-domain-threshold-overrides-table"`,
			`Latest override status for Touchless phases.`,
			`class="filter-input extra-query-param" name="pipeline" value="touchless"`,
			`>MRST override</nve-tag>`,
			`<nve-badge status="finished">Active</nve-badge>`,
			`data-tooltip-content="Override minimum"`,
			`operator@example.com`,
			`approved reduced cohort`,
			`data-create-threshold-override`,
			`data-revoke-threshold-override`,
			`data-override-id="` + fmt.Sprint(overrideID) + `"`,
			`data-override-phase="MRST"`,
			`data-topology-notifications-panel`,
			`data-notifications-endpoint="/screen-test/domain/dom1/notifications?pipeline=touchless"`,
			`Loading notifications…`,
			`/screen-test/domain/`,
			`/notifications`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("page missing notification detail %q", want)
			}
		}
		buttonIndex := strings.Index(body, `data-create-threshold-override`)
		overrideTableIndex := strings.Index(body, `id="table-screentest-domain-threshold-overrides-table"`)
		if buttonIndex < 0 || overrideTableIndex < 0 || buttonIndex > overrideTableIndex {
			t.Error("Add override button must remain above the threshold overrides table")
		}
		statusPanelIndex := strings.Index(body, `data-testid="topology-status-tab-panel"`)
		thresholdPanelIndex := strings.Index(body, `data-threshold-overrides-panel`)
		notificationPanelIndex := strings.Index(body, `data-topology-notifications-panel`)
		nodeTableIndex := strings.Index(body, `id="table-screentest-domain-detail-table"`)
		if statusPanelIndex < 0 || thresholdPanelIndex < 0 || notificationPanelIndex < 0 || nodeTableIndex < 0 ||
			statusPanelIndex >= nodeTableIndex || nodeTableIndex >= thresholdPanelIndex || thresholdPanelIndex >= notificationPanelIndex {
			t.Errorf("Domain detail order = status %d nodes %d threshold %d notification %d", statusPanelIndex, nodeTableIndex, thresholdPanelIndex, notificationPanelIndex)
		}
		// The block-duplicated n2 must render exactly one row.
		if n := strings.Count(body, `href="/screen-test/node/n2"`); n != 1 {
			t.Errorf("n2 rows = %d, want 1", n)
		}
		if n := strings.Count(body, `>n2</code>`); n != 1 {
			t.Errorf("n2 entries in topology node context = %d, want 1", n)
		}
		if strings.Index(body, `>n1</code>`) > strings.Index(body, `>n2</code>`) {
			t.Error("topology node context is not sorted by hostname")
		}
		// dom2's node must not leak into dom1's page.
		if strings.Contains(body, `href="/screen-test/node/n3"`) {
			t.Error("page lists n3, which belongs to another domain")
		}
		if strings.Contains(body, "fake00001") {
			t.Error("page lists a Slurm topology placeholder as a domain node")
		}
		if !strings.Contains(body, `data-col-id="prod_ready"`) {
			t.Error("page does not render the Pipeline Status column")
		}
		if !strings.Contains(body, `data-tooltip-content="Pipeline Status"`) {
			t.Error("page does not render the Pipeline Status header")
		}
		if strings.Contains(body, `filter-dropdown-screentest-domain-detail-table-prod_ready`) {
			t.Error("Pipeline Status must not render a filter control")
		}
		if strings.Contains(body, `data-tooltip-content="Prod Ready"`) {
			t.Error("page still renders the old Prod Ready header")
		}
	})

	t.Run("resolves topology once for a paginated table request", func(t *testing.T) {
		callsBefore := topologyProvider.hierarchyCalls
		domainDetailTablePage(t, module, "dom1", http.StatusOK)
		if calls := topologyProvider.hierarchyCalls - callsBefore; calls != 1 {
			t.Fatalf("GetTopologyHierarchyCtx() calls = %d, want 1", calls)
		}
	})

	t.Run("shows only the selected pipeline overrides", func(t *testing.T) {
		body := domainDetailPageWithQuery(t, module, "dom1", "pipeline=touchless-spec-testing&show_pre_reset_runs=true", http.StatusOK)
		for _, want := range []string{
			`data-threshold-overrides-panel`,
			`data-topology-notifications-panel`,
			`Loading notifications…`,
			`data-pipeline="touchless-spec-testing"`,
			`>FAST_IN_DOMAIN override</nve-tag>`,
			`spec fast cohort`,
			`href="/screen-test/node/n1"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("spec page missing shared or propagated content %q", want)
			}
		}
		for _, unwanted := range []string{`approved reduced cohort`, `>MRST override</nve-tag>`} {
			if strings.Contains(body, unwanted) {
				t.Errorf("spec page contains Touchless content %q", unwanted)
			}
		}
		manual := domainDetailPageWithQuery(t, module, "dom1", "pipeline=none", http.StatusOK)
		for _, unwanted := range []string{`data-threshold-overrides-panel`} {
			if strings.Contains(manual, unwanted) {
				t.Errorf("manual page contains pipeline panel %q", unwanted)
			}
		}
	})

	t.Run("serves the threshold table fragment", func(t *testing.T) {
		requestContext := tenant.NewContext(t.Context(), &tenant.TenantContext{
			SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
			TopologyAvailable: true,
		})
		requestContext = rbac.ContextWithScopeChecker(requestContext, func(_ context.Context, scope string) bool {
			return scope == ScopeScreentestView || scope == ScopeScreentestManage
		})
		req := httptest.NewRequest(http.MethodGet, "/screen-test/domain/dom1", nil).WithContext(requestContext)
		req.SetPathValue("domain", "dom1")
		req.Header.Set("HX-Request", "true")
		req.Header.Set("HX-Target", "table-content-"+domainThresholdOverridesTableID)
		rec := httptest.NewRecorder()

		module.handleDomainDetail(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("threshold table status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("X-Active-Threshold-Override-Count"); got != "1" {
			t.Errorf("active threshold override count = %q, want 1", got)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `>MRST override</nve-tag>`) {
			t.Errorf("threshold table fragment is missing the override: %s", body)
		}
		for _, pageOnly := range []string{`data-topology-notifications-panel`, `id="table-screentest-domain-detail-table"`} {
			if strings.Contains(body, pageOnly) {
				t.Errorf("threshold table fragment contains full-page content %q", pageOnly)
			}
		}
		req = httptest.NewRequest(http.MethodGet, "/screen-test/domain/dom1?pipeline=touchless-spec-testing&tab=threshold-overrides", nil).WithContext(requestContext)
		req.SetPathValue("domain", "dom1")
		req.Header.Set("HX-Request", "true")
		req.Header.Set("HX-Target", "table-content-"+domainThresholdOverridesTableID)
		rec = httptest.NewRecorder()
		module.handleDomainDetail(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `>FAST_IN_DOMAIN override</nve-tag>`) || strings.Contains(rec.Body.String(), `>MRST override</nve-tag>`) {
			t.Fatalf("spec threshold table did not retain pipeline scope: %d %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Header().Get("HX-Push-Url"), "pipeline=touchless-spec-testing") {
			t.Error("spec threshold table refresh URL dropped its pipeline")
		}
		if _, err := pipeline.CreatePipelineDomainThresholdOverride(requestContext, pool, "operator@example.com", pipeline.CreatePipelineDomainThresholdOverrideArgs{
			Scope: pipeline.TouchlessPipelineSpecScope(), DomainName: "dom1",
			Phases: []pipeline.PhaseType{pipeline.PhaseMRST}, MinNodes: 2,
			OverrideReason: "spec reduced cohort", CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		body = domainDetailPageWithQuery(t, module, "dom1", "pipeline=touchless-spec-testing", http.StatusOK)
		if !strings.Contains(body, "spec reduced cohort") || strings.Contains(body, "approved reduced cohort") {
			t.Fatal("spec detail must show only its own override")
		}
		req = httptest.NewRequest(http.MethodGet, "/screen-test/domain/dom1?pipeline=touchless-spec-testing&tab=threshold-overrides&sort=phase&dir=desc&page=1&page_size=1", nil).WithContext(requestContext)
		req.SetPathValue("domain", "dom1")
		req.Header.Set("HX-Request", "true")
		req.Header.Set("HX-Target", "table-content-"+domainThresholdOverridesTableID)
		rec = httptest.NewRecorder()
		module.handleDomainDetail(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "spec reduced cohort") || strings.Contains(rec.Body.String(), "approved reduced cohort") {
			t.Fatalf("spec fragment lost isolation: %d %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Header().Get("HX-Push-Url"), "pipeline=touchless-spec-testing") {
			t.Error("spec table refresh URL dropped its pipeline")
		}
	})

	t.Run("escapes topology hostnames in override context", func(t *testing.T) {
		const unsafeHostname = `node</code><script>alert(1)</script>`
		unsafeHierarchy, hierarchyErr := topology.NewHierarchy([]topology.NodeLocation{{
			NodeName: unsafeHostname, DomainName: "unsafe-domain",
		}})
		if hierarchyErr != nil {
			t.Fatalf("NewHierarchy() error = %v", hierarchyErr)
		}
		unsafeRegistry := newMockNodeRegistryProvider()
		unsafeRegistry.AddNode("", unsafeHostname, "dcn-unsafe")
		unsafeModule := &Module{
			logger:               slogt.New(t),
			pool:                 pool,
			mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
			topologyProvider:     &mockTopologyProvider{hierarchy: unsafeHierarchy},
			nodeRegistryProvider: unsafeRegistry,
		}

		body := domainDetailPage(t, unsafeModule, "unsafe-domain", http.StatusOK)
		if strings.Contains(body, unsafeHostname) {
			t.Error("page renders an unescaped topology hostname")
		}
		if !strings.Contains(body, `node&lt;/code&gt;&lt;script&gt;alert(1)&lt;/script&gt;`) {
			t.Error("page does not render the escaped topology hostname")
		}
	})

	t.Run("viewers see override data without management controls", func(t *testing.T) {
		body := domainDetailPageWithManagePermission(t, module, "dom1", http.StatusOK, false)
		for _, want := range []string{`>MRST override</nve-tag>`, `operator@example.com`, `approved reduced cohort`} {
			if !strings.Contains(body, want) {
				t.Errorf("viewer page missing %q", want)
			}
		}
		for _, unwanted := range []string{
			`>Add override</nve-button`,
			`data-override-id="` + fmt.Sprint(overrideID) + `"`,
			`id="row-actions-btn-screentest-domain-threshold-overrides-table`,
		} {
			if strings.Contains(body, unwanted) {
				t.Errorf("viewer page contains management control %q", unwanted)
			}
		}
	})

	t.Run("run links resolve to the orchestration workflow", func(t *testing.T) {
		body := domainDetailPage(t, module, "dom1", http.StatusOK)
		// n1's MNST cell has a run in orchestration 3, which recorded an
		// orchestration event, so that run links to its status page.
		if !strings.Contains(body, `href="/screen-test/status/wf-orch-3"`) {
			t.Errorf("expected a view-run link to the orchestration workflow\n%s", body)
		}
		// A run's own group-child workflow is never a status-page target.
		if strings.Contains(body, `href="/screen-test/status/wf-screen_test_snst_phase"`) {
			t.Error("group child workflow must not be linked as a status page")
		}
	})

	t.Run("unknown domain 404s", func(t *testing.T) {
		domainDetailPage(t, module, "no-such-domain", http.StatusNotFound)
	})

	t.Run("node filter narrows rows", func(t *testing.T) {
		body := domainDetailPageWithQuery(t, module, "dom1", "filter_node=n1", http.StatusOK)
		if got := strings.Count(body, `href="/screen-test/node/n1"`); got != 1 {
			t.Errorf("filtered page contains %d n1 rows, want 1", got)
		}
		if strings.Contains(body, `href="/screen-test/node/n2"`) {
			t.Error("filtered page contains n2")
		}
	})
}

func TestDomainDetailListsDirectRacks(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "domain-a-rack-01-node-01", DomainName: "domain-a", RackName: "rack-01"},
		{NodeName: "domain-a-rack-02-node-01", DomainName: "domain-a", RackName: "rack-02"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	registry.AddNode("", "domain-a-rack-01-node-01", "dcn-01")
	registry.AddNode("", "domain-a-rack-02-node-01", "dcn-02")
	topologyProvider := &mockTopologyProvider{hierarchy: hierarchy}
	module := &Module{
		logger:               slogt.New(t),
		pool:                 pool,
		mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider:     topologyProvider,
		nodeRegistryProvider: registry,
	}

	body := domainDetailPage(t, module, "domain-a", http.StatusOK)
	if !strings.Contains(body, `id="show-pre-reset-runs"`) {
		t.Error("Domain detail is missing the pre-reset history control")
	}
	for _, rack := range []string{"rack-01", "rack-02"} {
		if !strings.Contains(body, `href="/screen-test/domain/domain-a/rack/`+rack+`?pipeline=touchless"`) {
			t.Errorf("Domain detail does not link Rack %q", rack)
		}
	}
	for _, want := range []string{
		`<nve-breadcrumb>`,
		`Domain domain-a</span>`,
		`Choose a rack to view its nodes and ScreenTest results.`,
		`id="table-screentest-domain-racks-table"`,
		`data-topology-notifications-panel`,
		`data-threshold-overrides-panel`,
		`data-tooltip-content="Pipeline Status"`,
		`data-tooltip-content="Cleared Nodes"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("Domain Rack summary missing %q", want)
		}
	}
	if strings.Contains(body, `href="/screen-test/node/domain-a-rack-`) {
		t.Error("multi-Rack Domain bypasses the Rack summary and lists nodes")
	}
	if topologyProvider.hierarchyCalls != 1 {
		t.Errorf("GetTopologyHierarchyCtx() calls = %d, want 1", topologyProvider.hierarchyCalls)
	}

	preResetBody := domainDetailPageWithQuery(t, module, "domain-a", showPreResetRunsParam+"=true", http.StatusOK)
	for _, want := range []string{
		`name="show_pre_reset_runs"`,
		`checked`,
		`href="/screen-test/domains-summary?filter_in_cluster=yes&amp;pipeline=touchless&amp;show_pre_reset_runs=true"`,
		`href="/screen-test/domain/domain-a/rack/rack-01?pipeline=touchless&amp;show_pre_reset_runs=true"`,
	} {
		if !strings.Contains(preResetBody, want) {
			t.Errorf("Domain detail with pre-reset history missing %q", want)
		}
	}
}

func TestDomainDetailRejectsMixedRackMembership(t *testing.T) {
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "rack-node-01", DomainName: "domain-a", RackName: "rack-a"},
		{NodeName: "direct-node-01", DomainName: "domain-a"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	module := &Module{
		logger:           slogt.New(t),
		topologyProvider: &mockTopologyProvider{hierarchy: hierarchy},
	}

	body := domainDetailPage(t, module, "domain-a", http.StatusInternalServerError)
	if !strings.Contains(body, "domain topology mixes rack-scoped and direct nodes") {
		t.Errorf("mixed-membership response = %q", body)
	}
}

// Pipeline selection must flow from the URL through the production table
// closure, not a separate test-only data accessor.
func TestHandleDomainDetailSpecViewRendersFastPhaseEvents(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})

	now := time.Now().UTC().Truncate(time.Second)
	insert := func(t *testing.T, hostname, testKind string, eventType history.EventType, occurredAt time.Time, orchestrationID int64, tags ...string) {
		t.Helper()
		insertTaggedTestOrchestration(t, pool, ctx, orchestrationID, occurredAt, tags...)
		nodeID := "dcn-" + hostname
		rec := &history.ScreenTestHistory{
			OccurredAt:       occurredAt,
			OrchestrationID:  orchestrationID,
			Hostname:         &hostname,
			DatacenterNodeID: &nodeID,
			TestKind:         testKind,
			EventType:        eventType,
			WorkflowID:       "wf",
			RunID:            fmt.Sprintf("touchless-child-%d", orchestrationID),
		}
		if err := history.Insert(ctx, pool, rec); err != nil {
			t.Fatalf("failed to insert history record: %v", err)
		}
	}

	insert(t, "n1", "screen_test_fast_in_domain_phase", history.EventTypePassed, now.Add(-time.Hour), 1, pipeline.E2ETouchlessSpecPipelineTag)
	insert(t, "n1", "screen_test_snst_phase", history.EventTypeFailed, now, 2, E2ETouchlessPipelineTag)

	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "n1", DomainName: "dom1"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	registry.AddNode("", "n1", "dcn-n1")
	module := &Module{
		logger:    slogt.New(t),
		pool:      pool,
		mainStore: mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider: &mockTopologyProvider{
			hierarchy: hierarchy,
		},
		nodeRegistryProvider: registry,
	}

	body := domainDetailPageForView(t, module, "dom1", screenTestResultsView(pipeline.PipelineTouchlessSpecTesting), http.StatusOK, false)
	for _, want := range []string{
		`id="domain-phase-runs-n1-FAST_IN_DOMAIN"`,
		`1 FAST_IN_DOMAIN run</span>`,
		`<nve-badge status="finished">passed</nve-badge>`,
		`href="/screen-test/status/wf-orch-1"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("spec page missing %q", want)
		}
	}
	for _, unwanted := range []string{`id="domain-phase-runs-n1-SNST"`, `href="/screen-test/status/wf-orch-2"`} {
		if strings.Contains(body, unwanted) {
			t.Errorf("spec page contains Touchless result %q", unwanted)
		}
	}
}

func TestDomainDetailProdReadyMarks(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})

	hostnames := []string{"gpu-rack-b151-T01", "gpu-rack-b151-T02"}
	registry := newMockNodeRegistryProvider()
	for _, hostname := range hostnames {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}
	hierarchy, hierarchyErr := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: hostnames[0], DomainName: "dom1"},
		{NodeName: hostnames[1], DomainName: "dom1"},
	})
	if hierarchyErr != nil {
		t.Fatalf("NewHierarchy() error = %v", hierarchyErr)
	}

	module := &Module{
		logger:               slogt.New(t),
		pool:                 pool,
		mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider:     &mockTopologyProvider{hierarchy: hierarchy},
		nodeRegistryProvider: registry,
	}

	t.Run("no pipeline state renders no health marks", func(t *testing.T) {
		if body := domainDetailPage(t, module, "dom1", http.StatusOK); strings.Contains(body, "not ready") {
			t.Errorf("page carries a verdict for pipeline-untouched nodes")
		}
	})

	// One graduated node and one excluded node, written through the real
	// pipeline write path under the touchless pipeline scope. Only the
	// script_workflow_runs anchor has no exported helper.
	var scriptRunID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO script_workflow_runs (tenant_uuid, workflow_id, run_id, script_name, script_sha256, started_at, status, indexed_by_version)
		VALUES (@tenant_uuid, 'ti-screen-test-domain-detail', 'run-1', @script_name, 'test', NOW(), 'COMPLETED', 1)
		RETURNING id
	`, pgx.NamedArgs{
		"tenant_uuid": tenant.DefaultTenantUUID,
		"script_name": pipeline.TouchlessPipelineScriptName,
	}).Scan(&scriptRunID); err != nil {
		t.Fatalf("failed to insert script workflow run: %v", err)
	}
	run, err := pipeline.GetOrCreatePipelineRun(ctx, pool, pipeline.GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: scriptRunID,
		Scope:               pipeline.TouchlessPipelineScope(),
	})
	if err != nil {
		t.Fatalf("failed to create pipeline run: %v", err)
	}
	reason := "node did not meet the required launchable-node count"
	// nextStep mirrors the real writers: record_excluded parks the node at the
	// phase it was excluded from by passing that phase as its own next step,
	// while the healthy handoff clears it.
	for _, node := range []struct {
		hostname   string
		transition pipeline.NodeTransitionType
		phase      pipeline.PhaseType
		status     pipeline.PhaseStatusType
		reasonCode pipeline.ReasonCodeType
		reason     *string
		nextStep   pipeline.PhaseType
	}{
		{"gpu-rack-b151-T01", pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, nil, pipeline.PhaseNone},
		{"gpu-rack-b151-T02", pipeline.NodeTransitionExcluded, pipeline.PhaseMNST, pipeline.PhaseStatusSkipped, pipeline.ReasonCodeNodeNotEligible, &reason, pipeline.PhaseMNST},
	} {
		hostname := node.hostname
		if _, _, applyErr := pipeline.ApplyNodeTransition(ctx, pool,
			pipeline.NodeTransitionArgs{
				PipelineRunID:    run.ID,
				DatacenterNodeID: "dcn-" + node.hostname,
				Hostname:         &hostname,
				TransitionType:   node.transition,
				Phase:            node.phase,
				ReasonCode:       node.reasonCode,
				Reason:           node.reason,
			},
			pipeline.NodeStateArgs{
				DatacenterNodeID:   "dcn-" + node.hostname,
				Hostname:           &hostname,
				CurrentPhase:       node.phase,
				CurrentPhaseStatus: node.status,
				NextStep:           node.nextStep,
			}); applyErr != nil {
			t.Fatalf("failed to apply pipeline transition for %s: %v", node.hostname, applyErr)
		}
	}

	// T01 graduated and T02 was excluded: each gets its own mark, and both
	// explain themselves. T02 is the last row, so its badge must appear after
	// its hostname link.
	body := domainDetailPage(t, module, "dom1", http.StatusOK)
	notReadyBadge := `<nve-badge status="failed">not ready</nve-badge>`
	if n := strings.Count(body, notReadyBadge); n != 1 {
		t.Errorf("not-ready badges = %d, want 1", n)
	}
	if n := strings.Count(body, `<nve-badge status="finished">ready</nve-badge>`); n != 1 {
		t.Errorf("ready badges = %d, want 1", n)
	}
	if strings.Index(body, notReadyBadge) < strings.Index(body, `href="/screen-test/node/gpu-rack-b151-T02"`) {
		t.Errorf("not-ready badge is not on T02's row")
	}
	for _, want := range []string{
		`<nve-toggletip id="domain-node-pipeline-gpu-rack-b151-T02"`,
		`popovertarget="domain-node-pipeline-gpu-rack-b151-T02"`,
		`>Excluded<`,
		`>MNST · skipped<`,
		`>Node Not Eligible<`,
		`>node did not meet the required launchable-node count<`,
		// The graduated node explains itself through the same popup.
		`<nve-toggletip id="domain-node-pipeline-gpu-rack-b151-T01"`,
		`popovertarget="domain-node-pipeline-gpu-rack-b151-T01"`,
		`>Moved to Healthy<`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("domain detail popup missing %q", want)
		}
	}
}

func TestDomainDetailCellFormatters(t *testing.T) {
	at := time.Date(2026, 7, 9, 15, 4, 5, 0, time.UTC)

	t.Run("retried phase collapses into a count opening a run list", func(t *testing.T) {
		got := string(formatDomainDetailPhaseCell(domainDetailPhaseCell{
			hostname: "gpu-rack-b152-T02",
			phase:    pipeline.PhaseSNST,
			runs: []domainHostRun{
				{Status: history.EventTypePassed, WorkflowID: "wf-retry", StatusWorkflowID: "orch-retry", TestKind: "screen_test_snst_phase", OccurredAt: at},
				// No orchestration events recorded (v2-era run): the list
				// entry renders without a link.
				{Status: history.EventTypeFailed, WorkflowID: "wf-first", TestKind: "screen_test_snst_phase", OccurredAt: at.Add(-time.Hour)},
			},
		}))
		wantContains := []string{
			`<nve-toggletip id="domain-phase-runs-gpu-rack-b152-T02-SNST"`,
			`popovertarget="domain-phase-runs-gpu-rack-b152-T02-SNST"`,
			`<nve-badge status="finished">passed</nve-badge>`,
			`2 SNST runs</span>`,
			`<a nve-text="link" href="/screen-test/status/orch-retry">view run</a>`,
			// The earlier attempt failed, so the retry count carries the
			// failure color to flag churn on an otherwise-green cell.
			`<span nve-text="body sm medium" style="color: var(--nve-sys-status-failed-color)">×2</span>`,
			`>snst_phase</span>`,
			`<time-renderer timestamp="2026-07-09T15:04:05Z"></time-renderer>`,
		}
		for _, want := range wantContains {
			if !strings.Contains(got, want) {
				t.Errorf("cell missing %q\ngot: %s", want, got)
			}
		}
		// Phase-runner workflow IDs are never link targets — the status page
		// cannot resolve them — and a run without an orchestration gets no
		// link at all.
		for _, stale := range []string{`href="/screen-test/status/wf-retry"`, `href="/screen-test/status/wf-first"`} {
			if strings.Contains(got, stale) {
				t.Errorf("cell links a phase-runner workflow ID %q\ngot: %s", stale, got)
			}
		}
	})

	t.Run("retries without failures keep an unstyled count", func(t *testing.T) {
		got := string(formatDomainDetailPhaseCell(domainDetailPhaseCell{
			hostname: "gpu-rack-b152-T03",
			phase:    pipeline.PhaseWLST,
			runs: []domainHostRun{
				{Status: history.EventTypePassed, WorkflowID: "wf-b", TestKind: "screen_test_workload_screen_test_example_a_only", OccurredAt: at},
				{Status: history.EventTypePassed, WorkflowID: "wf-a", TestKind: "screen_test_workload_screen_test_example_b_only", OccurredAt: at.Add(-time.Hour)},
			},
		}))
		if !strings.Contains(got, `<span nve-text="body sm medium">×2</span>`) {
			t.Errorf("expected unstyled ×2 count, got: %s", got)
		}
		// Each workload keeps its own name in the run list.
		for _, kind := range []string{">example_a_only</span>", ">example_b_only</span>"} {
			if !strings.Contains(got, kind) {
				t.Errorf("run list missing workload %q\ngot: %s", kind, got)
			}
		}
	})

	t.Run("no runs and non-cell values render dashes", func(t *testing.T) {
		if got := string(formatDomainDetailPhaseCell(domainDetailPhaseCell{hostname: "h", phase: pipeline.PhaseSNST})); got != "-" {
			t.Errorf("empty cell = %q, want -", got)
		}
		if got := string(formatDomainDetailPhaseCell(nil)); got != "-" {
			t.Errorf("non-cell value = %q, want -", got)
		}
		if got := string(formatDomainDetailDCNCell(nil)); got != "-" {
			t.Errorf("non-string DCN value = %q, want -", got)
		}
		if got := string(formatDomainDetailProdReadyCell(nil)); got != "-" {
			t.Errorf("non-prod-ready value = %q, want -", got)
		}
		if got := string(formatDomainDetailProdReadyCell(domainDetailProdReady{Hostname: "h"})); got != "-" {
			t.Errorf("pipeline-untouched node = %q, want -", got)
		}
	})

	t.Run("prod ready cell explains a graduated node too", func(t *testing.T) {
		got := string(formatDomainDetailProdReadyCell(domainDetailProdReady{
			Hostname: "gpu-rack-b152-T09",
			LastPipelineTransition: &pipeline.NodeLastTransition{
				TransitionType:     pipeline.NodeTransitionMovedToHealthy,
				CurrentPhase:       pipeline.PhaseWLST,
				CurrentPhaseStatus: pipeline.PhaseStatusPassed,
				ReasonCode:         pipeline.ReasonCodeNone,
				CreatedAt:          at,
			},
		}))
		for _, want := range []string{
			`<nve-badge status="finished">ready</nve-badge>`,
			`<nve-toggletip id="domain-node-pipeline-gpu-rack-b152-T09"`,
			`popovertarget="domain-node-pipeline-gpu-rack-b152-T09"`,
			`>Moved to Healthy<`,
			`>WLST · passed<`,
			`<time-renderer timestamp="2026-07-09T15:04:05Z"></time-renderer>`,
		} {
			if !strings.Contains(got, want) {
				t.Errorf("ready cell missing %q\ngot: %s", want, got)
			}
		}
		if strings.Contains(got, `status="failed"`) {
			t.Errorf("graduated node must not carry a failed badge\ngot: %s", got)
		}
	})

	t.Run("dcn cell renders the node ID as code", func(t *testing.T) {
		got := string(formatDomainDetailDCNCell("S889914X0000001"))
		if want := `<span nve-text="code sm" title="Datacenter node ID (the node argument for runbooks/REPL commands)">S889914X0000001</span>`; got != want {
			t.Errorf("dcn cell = %q, want %q", got, want)
		}
	})

	t.Run("prod ready cell explains a not-ready badge", func(t *testing.T) {
		reason := "<img src=x> & additional detail"
		got := string(formatDomainDetailProdReadyCell(domainDetailProdReady{
			Hostname: "gpu-rack-b152-T01",
			LastPipelineTransition: &pipeline.NodeLastTransition{
				TransitionType:     pipeline.NodeTransitionExcluded,
				CurrentPhase:       pipeline.PhaseMNST,
				CurrentPhaseStatus: pipeline.PhaseStatusSkipped,
				ReasonCode:         pipeline.ReasonCodeNodeNotEligible,
				Reason:             &reason,
				CreatedAt:          at,
			},
		}))
		wantContains := []string{
			`<nve-toggletip id="domain-node-pipeline-gpu-rack-b152-T01"`,
			`popovertarget="domain-node-pipeline-gpu-rack-b152-T01"`,
			`<nve-badge status="failed">not ready</nve-badge>`,
			`>Excluded<`,
			`>MNST · skipped<`,
			`>Node Not Eligible<`,
			`&lt;img src=x&gt; &amp; additional detail`,
			`<time-renderer timestamp="2026-07-09T15:04:05Z"></time-renderer>`,
		}
		for _, want := range wantContains {
			if !strings.Contains(got, want) {
				t.Errorf("prod ready cell missing %q\ngot: %s", want, got)
			}
		}
		if strings.Contains(got, reason) {
			t.Errorf("prod-ready popup must escape its reason\ngot: %s", got)
		}
	})

	t.Run("run labels disambiguate script and kind", func(t *testing.T) {
		tests := []struct {
			name string
			run  domainHostRun
			want string
		}{
			{
				"v2 sequence",
				domainHostRun{TestKind: "screen_test_screentest_sequence", WorkflowID: "screentest-validation-screen_test_v2.star-screen_test_screentest_sequence-c1adcbc0-phase-1-SNST"},
				"screen_test_v2 · sequence",
			},
			{
				"v3 sequence differs from v2 by script alone",
				domainHostRun{TestKind: "screen_test_screentest_sequence", WorkflowID: "screentest-validation-screen_test_v3.star-screen_test_screentest_sequence-c1adcbc0-phase-1-SNST"},
				"screen_test_v3 · sequence",
			},
			{
				"workloads differ by kind under one script",
				domainHostRun{TestKind: "screen_test_workload_screen_test_example_a_only", WorkflowID: "screentest-validation-example_screen_test.star-screen_test_workload_screen_test_example_a_only-ee768c28-phase-1-Single_Group"},
				"example_screen_test · example_a_only",
			},
			{
				"unparseable workflow ID falls back to the kind",
				domainHostRun{TestKind: "screen_test_snst_phase", WorkflowID: "wf-retry"},
				"snst_phase",
			},
			{
				"length-capped hashed ID falls back to the kind",
				domainHostRun{TestKind: "screen_test_snst_phase", WorkflowID: "screentest-validation-9f2c4a6e8b0d"},
				"snst_phase",
			},
		}
		for _, tt := range tests {
			if got := domainRunLabel(tt.run); got != tt.want {
				t.Errorf("%s: domainRunLabel() = %q, want %q", tt.name, got, tt.want)
			}
		}
	})
}

// A domain that left the topology still has screen test history; opening it
// from the Domains Summary must render that history instead of 404ing.
func TestDomainDetailRendersDepartedDomain(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
	now := time.Now().UTC().Truncate(time.Second)
	for i, hostname := range []string{"n1", "dep-01", "dep-02", "mgmt1"} {
		nodeID := "dcn-" + hostname
		occurredAt := now.Add(-time.Duration(i+1) * time.Hour)
		orchestrationID := int64(i + 1)
		// Tag the run so it counts under the default (touchless) results view.
		insertMainTestOrchestration(t, pool, ctx, orchestrationID, occurredAt)
		if err := history.Insert(ctx, pool, &history.ScreenTestHistory{
			OccurredAt:       occurredAt,
			OrchestrationID:  orchestrationID,
			Hostname:         &hostname,
			DatacenterNodeID: &nodeID,
			TestKind:         "screen_test_snst_phase",
			EventType:        history.EventTypePassed,
			WorkflowID:       "wf",
			RunID:            "run",
		}); err != nil {
			t.Fatalf("failed to insert history record: %v", err)
		}
	}

	// Only dom1 is still in topology; dep-dom has to come from the provider's
	// per-host placement.
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{{NodeName: "n1", DomainName: "dom1"}})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	for _, hostname := range []string{"n1", "dep-01", "dep-02"} {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}
	// mgmt1 is absent on purpose: it is outside the naming scheme.
	domainNameByHost := map[string]string{"dep-01": "dep-dom", "dep-02": "dep-dom"}
	newModule := func(provider *mockTopologyProvider) *Module {
		provider.hierarchy = hierarchy
		return &Module{
			logger:               slogt.New(t),
			pool:                 pool,
			mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
			topologyProvider:     provider,
			nodeRegistryProvider: registry,
		}
	}

	t.Run("racked domain lists its racks and their nodes", func(t *testing.T) {
		module := newModule(&mockTopologyProvider{
			domainNameByHost: domainNameByHost,
			rackNameByHost:   map[string]string{"dep-01": "rack-01", "dep-02": "rack-02"},
		})
		body := domainDetailPage(t, module, "dep-dom", http.StatusOK)
		for _, want := range []string{
			`Domain dep-dom</span>`,
			`href="/screen-test/domain/dep-dom/rack/rack-01?pipeline=touchless"`,
			`href="/screen-test/domain/dep-dom/rack/rack-02?pipeline=touchless"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("departed domain detail missing %q", want)
			}
		}
		if strings.Contains(body, `href="/screen-test/node/n1"`) {
			t.Error("departed domain detail lists a host that is still in topology")
		}

		body = rackDetailPage(t, module, "dep-dom", "rack-01", http.StatusOK)
		if !strings.Contains(body, `href="/screen-test/node/dep-01"`) {
			t.Errorf("departed rack detail missing dep-01\n%s", body)
		}
		if strings.Contains(body, "dep-02") {
			t.Error("departed rack detail lists a node from another rack")
		}
		rackDetailPage(t, module, "dep-dom", "missing", http.StatusNotFound)
	})

	t.Run("domain without racks lists its nodes", func(t *testing.T) {
		module := newModule(&mockTopologyProvider{domainNameByHost: domainNameByHost})
		body := domainDetailPage(t, module, "dep-dom", http.StatusOK)
		for _, want := range []string{
			`href="/screen-test/node/dep-01"`,
			`href="/screen-test/node/dep-02"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("departed domain detail missing %q", want)
			}
		}
		if strings.Contains(body, `href="/screen-test/node/n1"`) {
			t.Error("departed domain detail lists a host that is still in topology")
		}
		if hostnames, err := module.domainHostnames(ctx, "dep-dom"); err != nil || len(hostnames) != 2 {
			t.Errorf("domainHostnames() = %v, %v; want dep-01 and dep-02", hostnames, err)
		}
	})

	t.Run("domain with no tested hosts 404s", func(t *testing.T) {
		module := newModule(&mockTopologyProvider{domainNameByHost: domainNameByHost})
		domainDetailPage(t, module, "never-tested", http.StatusNotFound)
	})

	t.Run("rack naming not configured 404s", func(t *testing.T) {
		module := newModule(&mockTopologyProvider{domainNameNotConfigured: true})
		domainDetailPage(t, module, "dep-dom", http.StatusNotFound)
	})

	t.Run("history before a pipeline reset still resolves for overrides", func(t *testing.T) {
		scope := pipeline.TouchlessPipelineScope()
		if _, err := pool.Exec(ctx, `
			INSERT INTO screentest_pipeline_resets
				(tenant_uuid, script_name, entrypoint_name, datacenter_node_id, created_by, reset_at)
			VALUES
				(@tenant_uuid, @script_name, @entrypoint_name, 'dcn-dep-01', 'test', @reset_at),
				(@tenant_uuid, @script_name, @entrypoint_name, 'dcn-dep-02', 'test', @reset_at)`,
			pgx.NamedArgs{
				"tenant_uuid":     tenant.DefaultTenantUUID,
				"script_name":     scope.ScriptName,
				"entrypoint_name": scope.EntrypointName,
				"reset_at":        now,
			}); err != nil {
			t.Fatalf("insert pipeline resets: %v", err)
		}
		module := newModule(&mockTopologyProvider{domainNameByHost: domainNameByHost})
		// The page hides pre-reset runs by default, so the domain is gone
		// until the toggle brings them back.
		domainDetailPage(t, module, "dep-dom", http.StatusNotFound)
		domainDetailPageWithQuery(t, module, "dep-dom", showPreResetRunsParam+"=true", http.StatusOK)
		// The override API carries no view or toggle, so it must resolve the
		// domain the toggled page shows.
		if hostnames, err := module.domainHostnames(ctx, "dep-dom"); err != nil || len(hostnames) != 2 {
			t.Errorf("domainHostnames() = %v, %v; want dep-01 and dep-02", hostnames, err)
		}
	})
}
