// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

func rackDetailPage(t *testing.T, module *Module, domain, rack string, wantStatus int) string {
	return rackDetailPageWithQuery(t, module, domain, rack, "", wantStatus)
}

func rackDetailPageWithQuery(t *testing.T, module *Module, domain, rack, rawQuery string, wantStatus int) string {
	t.Helper()
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	requestURL := rackDetailPath(domain, rack)
	if rawQuery != "" {
		requestURL += "?" + rawQuery
	}
	req := httptest.NewRequest(http.MethodGet, requestURL, nil).WithContext(ctx)
	req.SetPathValue("domain", domain)
	req.SetPathValue("rack", rack)
	rec := httptest.NewRecorder()
	module.handleRackDetail(rec, req)
	if rec.Code != wantStatus {
		t.Fatalf("rack detail (%q, %q) status = %d, want %d: %s", domain, rack, rec.Code, wantStatus, rec.Body.String())
	}
	return rec.Body.String()
}

func TestFormatRackIndicatorsCell(t *testing.T) {
	html := string(formatDomainIndicatorsCell(domainIndicatorsCell{
		Notifications:   pipelineNotificationSummary{RackActions: 2},
		RackActionsPath: "/screen-test/domain/domain-a/rack/rack-a?pipeline=touchless-spec-testing&show_pre_reset_runs=true&tab=action-notifications",
	}))
	for _, want := range []string{
		`color="blue-cobalt"`, `name="exclamation-triangle"`, "Rack actions: 2",
		`data-topology-indicator-url="/screen-test/domain/domain-a/rack/rack-a?pipeline=touchless-spec-testing&amp;show_pre_reset_runs=true&amp;tab=action-notifications"`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("rack indicators missing %q: %s", want, html)
		}
	}
	for _, unwanted := range []string{"Domain actions", "threshold override", "in this Domain"} {
		if strings.Contains(html, unwanted) {
			t.Errorf("rack indicators contain %q: %s", unwanted, html)
		}
	}
}

func TestHandleRackDetailUsesContainedNodes(t *testing.T) {
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "domain-a-rack-01-node-01", DomainName: "domain-a", RackName: "rack-01"},
		{NodeName: "domain-a-rack-01-node-02", DomainName: "domain-a", RackName: "rack-01"},
		{NodeName: "domain-a-rack-02-node-01", DomainName: "domain-a", RackName: "rack-02"},
		// Rack names are only unique within their parent Domain.
		{NodeName: "domain-b-rack-01-node-01", DomainName: "domain-b", RackName: "rack-01"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	for _, hostname := range []string{
		"domain-a-rack-01-node-01",
		"domain-a-rack-01-node-02",
		"domain-a-rack-02-node-01",
		"domain-b-rack-01-node-01",
	} {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}
	topologyProvider := &mockTopologyProvider{hierarchy: hierarchy}
	module := &Module{
		logger:               slogt.New(t),
		pool:                 dbtest.NewMaestroTestDB(t),
		topologyProvider:     topologyProvider,
		nodeRegistryProvider: registry,
	}

	body := rackDetailPage(t, module, "domain-a", "rack-01", http.StatusOK)
	for _, want := range []string{
		`id="show-pre-reset-runs"`,
		`href="/screen-test/domain/domain-a?pipeline=touchless"`,
		`Rack rack-01</span>`,
		`id="topology-detail-tabs"`,
		`>Rack status</nve-tabs-item`,
		`<span>Action notifications</span>`,
		`data-open-notifications-count`,
		`data-topology-notifications-panel`,
		`data-notifications-endpoint="/screen-test/domain/domain-a/rack/rack-01/notifications?pipeline=touchless"`,
		`id="table-screentest-rack-detail-table"`,
		`href="/screen-test/node/domain-a-rack-01-node-01"`,
		`href="/screen-test/node/domain-a-rack-01-node-02"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("Rack detail missing %q", want)
		}
	}
	for _, unwanted := range []string{
		`domain-a-rack-02-node-01`,
		`domain-b-rack-01-node-01`,
		`data-threshold-overrides-panel`,
		`data-domain-infrastructure-stat`,
	} {
		if strings.Contains(body, unwanted) {
			t.Errorf("Rack detail contains out-of-scope content %q", unwanted)
		}
	}
	if topologyProvider.hierarchyCalls != 1 {
		t.Errorf("GetTopologyHierarchyCtx() calls = %d, want 1", topologyProvider.hierarchyCalls)
	}

	preResetBody := rackDetailPageWithQuery(t, module, "domain-a", "rack-01", showPreResetRunsParam+"=true", http.StatusOK)
	for _, want := range []string{
		`name="show_pre_reset_runs"`,
		`checked`,
		`href="/screen-test/domains-summary?filter_in_cluster=yes&amp;pipeline=touchless&amp;show_pre_reset_runs=true"`,
		`href="/screen-test/domain/domain-a?pipeline=touchless&amp;show_pre_reset_runs=true"`,
		`href="/screen-test/node/domain-a-rack-01-node-01"`,
	} {
		if !strings.Contains(preResetBody, want) {
			t.Errorf("Rack detail with pre-reset history missing %q", want)
		}
	}
	rackDetailPage(t, module, "domain-a", "missing", http.StatusNotFound)
	rackDetailPage(t, module, "missing", "rack-01", http.StatusNotFound)
}

func TestDomainDetailShowsTraditionalDomainAsOneRack(t *testing.T) {
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "node-01", DomainName: "domain-a", RackName: "domain-a"},
		{NodeName: "node-02", DomainName: "domain-a", RackName: "domain-a"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	registry.AddNode("", "node-01", "dcn-node-01")
	registry.AddNode("", "node-02", "dcn-node-02")
	module := &Module{
		logger:               slogt.New(t),
		pool:                 dbtest.NewMaestroTestDB(t),
		mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider:     &mockTopologyProvider{hierarchy: hierarchy},
		nodeRegistryProvider: registry,
	}

	body := domainDetailPage(t, module, "domain-a", http.StatusOK)
	if !strings.Contains(body, `href="/screen-test/domain/domain-a/rack/domain-a?pipeline=touchless"`) {
		t.Errorf("traditional Domain detail does not link its equal-name Rack: %s", body)
	}
	if rows := strings.Count(body, `data-row-index="0"`); rows != 1 {
		t.Errorf("traditional Domain Rack rows = %d, want 1", rows)
	}
	if strings.Contains(body, `data-row-index="1"`) {
		t.Errorf("traditional Domain contains more than one Rack row: %s", body)
	}
	if strings.Contains(body, `href="/screen-test/node/node-01"`) {
		t.Error("traditional Domain bypasses its explicit Rack tier")
	}
}

func TestRackDetailTableNavigationPreservesTenant(t *testing.T) {
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "node-01", DomainName: "domain-a", RackName: "rack-01"},
		{NodeName: "node-02", DomainName: "domain-a", RackName: "rack-01"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	registry.AddNode("", "node-01", "dcn-node-01")
	registry.AddNode("", "node-02", "dcn-node-02")
	module := &Module{
		logger:               slogt.New(t),
		pool:                 dbtest.NewMaestroTestDB(t),
		topologyProvider:     &mockTopologyProvider{hierarchy: hierarchy},
		nodeRegistryProvider: registry,
	}

	const tenantID = "tenant-a"
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		TenantID:          tenantID,
		SelectedTenants:   []uuid.UUID{tenant.DefaultTenantUUID},
		TopologyAvailable: true,
	})
	req := httptest.NewRequest(http.MethodGet, rackDetailPath("domain-a", "rack-01")+"?page=2&page_size=1&tenant="+tenantID+"&"+showPreResetRunsParam+"=true", nil).WithContext(ctx)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Target", "table-content-screentest-rack-detail-table")
	req.SetPathValue("domain", "domain-a")
	req.SetPathValue("rack", "rack-01")
	rec := httptest.NewRecorder()
	module.handleRackDetail(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("rack table navigation status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	pushURL, err := url.Parse(rec.Header().Get("HX-Push-Url"))
	if err != nil {
		t.Fatalf("parse HX-Push-Url: %v", err)
	}
	if got := pushURL.Query().Get(tenant.QueryParam); got != tenantID {
		t.Errorf("HX-Push-Url tenant = %q, want %q", got, tenantID)
	}
	if got := pushURL.Query().Get(showPreResetRunsParam); got != "true" {
		t.Errorf("HX-Push-Url %s = %q, want true", showPreResetRunsParam, got)
	}
}

func TestGetDomainRacksDataRollsUpContainedNodeState(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "rack-a-node-01", DomainName: "domain-a", RackName: "rack-a"},
		{NodeName: "rack-a-node-02", DomainName: "domain-a", RackName: "rack-a"},
		{NodeName: "rack-b-node-01", DomainName: "domain-a", RackName: "rack-b"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	for _, hostname := range []string{"rack-a-node-01", "rack-a-node-02", "rack-b-node-01"} {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}
	module := &Module{
		logger:               slogt.New(t),
		pool:                 pool,
		mainStore:            mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider:     &mockTopologyProvider{hierarchy: hierarchy},
		nodeRegistryProvider: registry,
	}
	hostname := "rack-a-node-01"
	nodeID := "dcn-" + hostname
	occurredAt := time.Now().UTC().Truncate(time.Second)
	for _, orchestrationID := range []int64{1, 2} {
		insertTaggedTestOrchestration(t, pool, ctx, orchestrationID, occurredAt, pipeline.E2ETouchlessSpecPipelineTag)
	}
	if insertErr := history.Insert(ctx, pool, &history.ScreenTestHistory{
		OccurredAt:       occurredAt,
		OrchestrationID:  1,
		Hostname:         &hostname,
		DatacenterNodeID: &nodeID,
		TestKind:         "screen_test_snst_phase",
		EventType:        history.EventTypePassed,
		WorkflowID:       "wf-snst",
		RunID:            "run-snst",
	}); insertErr != nil {
		t.Fatalf("insert history: %v", insertErr)
	}
	if insertErr := history.Insert(ctx, pool, &history.ScreenTestHistory{
		OccurredAt:       occurredAt,
		OrchestrationID:  2,
		Hostname:         &hostname,
		DatacenterNodeID: &nodeID,
		TestKind:         "screen_test_fast_in_domain_phase",
		EventType:        history.EventTypePassed,
		WorkflowID:       "wf-fast-in-domain",
		RunID:            "run-fast-in-domain",
	}); insertErr != nil {
		t.Fatalf("insert fast in-domain history: %v", insertErr)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin notification transaction: %v", err)
	}
	changed, err := claimPipelineNotificationState(ctx, tx, sendPipelineNotificationArgs{
		Channel:         "test-channel",
		Status:          "NEEDS_ACTION",
		ScriptName:      pipeline.TouchlessPipelineScriptName,
		EntrypointName:  pipeline.TouchlessPipelineSpecEntrypointName,
		NotificationKey: "rack-a-action",
		PipelineRunID:   1,
		DomainName:      "domain-a",
		RackName:        "rack-a",
		NodeHostnames:   []string{"rack-a-node-01"},
	})
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("claim Rack notification: %v", err)
	}
	if !changed {
		_ = tx.Rollback(ctx)
		t.Fatal("new Rack notification was not claimed")
	}
	if commitErr := tx.Commit(ctx); commitErr != nil {
		t.Fatalf("commit Rack notification: %v", commitErr)
	}

	racks := hierarchy.Root().Child(topology.ScopeTypeDomain, "domain-a").ChildrenOfType(topology.ScopeTypeRack)
	specView := screenTestResultsView(pipeline.PipelineTouchlessSpecTesting)
	data, err := module.getDomainRacksData(ctx, "domain-a", racks, specView, htmlutil.TableRequest{
		Page: 1, PageSize: 50, SortColumn: "rack", Filters: map[string]string{},
	})
	if err != nil {
		t.Fatalf("getDomainRacksData() error = %v", err)
	}
	if data.TotalItems != 2 {
		t.Fatalf("Rack rows = %d, want 2", data.TotalItems)
	}
	wantNodes := map[string]int{"rack-a": 2, "rack-b": 1}
	for _, item := range data.Rows {
		row := item.(map[string]any)
		rack := row["rack"].(string)
		if got := row["nodes"].(int); got != wantNodes[rack] {
			t.Errorf("%s node count = %d, want %d", rack, got, wantNodes[rack])
		}
		cell := row["snst"].(domainPhaseCell)
		wantStatus := phaseCellNone
		if rack == "rack-a" {
			wantStatus = phaseCellPart
			if got, ok := row["last_activity"].(time.Time); !ok || !got.Equal(occurredAt) {
				t.Errorf("rack-a Last Activity = %#v, want %s", row["last_activity"], occurredAt)
			}
		}
		if cell.Status != wantStatus {
			t.Errorf("%s SNST = %s, want %s", rack, cell.Status, wantStatus)
		}
		fastInDomainCell := row["fast_in_domain"].(domainPhaseCell)
		if fastInDomainCell.Status != wantStatus {
			t.Errorf("%s FAST_IN_DOMAIN = %s, want %s", rack, fastInDomainCell.Status, wantStatus)
		}
		if got := row["prod_ready"]; got != prodReadyNotStarted {
			t.Errorf("%s Pipeline Status = %v, want %s", rack, got, prodReadyNotStarted)
		}
		wantNotifications := 0
		if rack == "rack-a" {
			wantNotifications = 1
		}
		if got := domainIndicatorCount(row["notifications"]); got != wantNotifications {
			t.Errorf("%s notifications = %v, want %d", rack, got, wantNotifications)
		}
	}

	filtered, err := module.getDomainRacksData(ctx, "domain-a", racks, specView, htmlutil.TableRequest{
		Page: 1, PageSize: 50, SortColumn: "rack", Filters: map[string]string{"rack": "rack-b"},
	})
	if err != nil {
		t.Fatalf("filtered getDomainRacksData() error = %v", err)
	}
	if filtered.TotalItems != 1 || filtered.Rows[0].(map[string]any)["rack"] != "rack-b" {
		t.Errorf("filtered Rack rows = %#v, want only rack-b", filtered.Rows)
	}

	specScope := pipeline.TouchlessPipelineSpecScope()
	if _, resetErr := pool.Exec(ctx, `
		INSERT INTO screentest_pipeline_resets
			(tenant_uuid, script_name, entrypoint_name, datacenter_node_id, created_by, reset_at)
		VALUES ($1, $2, $3, $4, 'test', $5)`,
		tenant.DefaultTenantUUID,
		specScope.ScriptName,
		specScope.EntrypointName,
		nodeID,
		occurredAt.Add(time.Minute),
	); resetErr != nil {
		t.Fatalf("insert pipeline reset: %v", resetErr)
	}

	resetAware, err := module.getDomainRacksData(ctx, "domain-a", racks, specView, htmlutil.TableRequest{
		Page: 1, PageSize: 50, SortColumn: "rack", Filters: map[string]string{"rack": "rack-a"},
	})
	if err != nil {
		t.Fatalf("reset-aware getDomainRacksData() error = %v", err)
	}
	if got := resetAware.Rows[0].(map[string]any)["snst"].(domainPhaseCell).Status; got != phaseCellNone {
		t.Errorf("reset-aware rack SNST = %s, want %s", got, phaseCellNone)
	}

	withPreReset, err := module.getDomainRacksData(ctx, "domain-a", racks, specView, htmlutil.TableRequest{
		Page: 1, PageSize: 50, SortColumn: "rack", Filters: map[string]string{
			"rack":                "rack-a",
			showPreResetRunsParam: "true",
		},
	})
	if err != nil {
		t.Fatalf("pre-reset getDomainRacksData() error = %v", err)
	}
	if got := withPreReset.Rows[0].(map[string]any)["snst"].(domainPhaseCell).Status; got != phaseCellPart {
		t.Errorf("pre-reset rack SNST = %s, want %s", got, phaseCellPart)
	}

	sorted, err := module.getDomainRacksData(ctx, "domain-a", racks, specView, htmlutil.TableRequest{
		Page: 1, PageSize: 50, SortColumn: "notifications", SortDir: htmlutil.SortDesc, Filters: map[string]string{},
	})
	if err != nil {
		t.Fatalf("notification-sorted getDomainRacksData() error = %v", err)
	}
	if sorted.Rows[0].(map[string]any)["rack"] != "rack-a" {
		t.Errorf("notification-sorted Rack rows = %#v, want rack-a first", sorted.Rows)
	}
}

func TestRackDetailRequiresTopology(t *testing.T) {
	module := &Module{}
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{TopologyAvailable: false})
	req := httptest.NewRequest(http.MethodGet, rackDetailPath("domain-a", "rack-01"), nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	module.handleRackDetail(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
}

// no registry row is a normal state, a tenant that never ran the pipeline or
// none since the deploy, so the default view's domain pages still render
func TestDomainPagesRenderWithNoRegisteredPipeline(t *testing.T) {
	t.Parallel()
	hierarchy, err := topology.NewHierarchy([]topology.NodeLocation{
		{NodeName: "node-01", DomainName: "domain-a", RackName: "domain-a"},
		{NodeName: "node-02", DomainName: "domain-a", RackName: "domain-a"},
	})
	if err != nil {
		t.Fatalf("NewHierarchy() error = %v", err)
	}
	registry := newMockNodeRegistryProvider()
	registry.AddNode("", "node-01", "dcn-node-01")
	registry.AddNode("", "node-02", "dcn-node-02")
	block := topology.NewBlock(0, "domain-a", "", []string{"node-01", "node-02"})
	block.DomainName = "domain-a"
	module := &Module{
		logger:    slogt.New(t),
		pool:      dbtest.NewMaestroTestDB(t),
		mainStore: mockstore.NewMockStore(mockstore.MockStoreData{}),
		topologyProvider: &mockTopologyProvider{
			topology:  &topology.Topology{Blocks: []*topology.Block{block}},
			hierarchy: hierarchy,
		},
		nodeRegistryProvider: registry,
	}

	domainDetailPage(t, module, "domain-a", http.StatusOK)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
	data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
	if err != nil {
		t.Fatalf("getDomainsSummaryData() error = %v", err)
	}
	if len(data.Rows) != 1 {
		t.Errorf("domains summary rows = %d, want domain-a", len(data.Rows))
	}
}
