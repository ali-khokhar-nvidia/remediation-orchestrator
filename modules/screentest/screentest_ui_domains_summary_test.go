// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline/pipelinetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

func TestParseScreenTestResultsView(t *testing.T) {
	tests := []struct {
		value   string
		want    screenTestResultsView
		wantErr bool
	}{
		{value: "", want: screenTestResultsViewTouchless},
		{value: "touchless", want: screenTestResultsViewTouchless},
		{value: "touchless-spec-testing", want: screenTestResultsView(pipeline.PipelineTouchlessSpecTesting)},
		{value: "none", want: screenTestResultsViewManual},
		{value: "all", wantErr: true},
		{value: "unknown", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			got, err := parseScreenTestResultsView(tt.value)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseScreenTestResultsView(%q) error = %v, wantErr %v", tt.value, err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("parseScreenTestResultsView(%q) = %q, want %q", tt.value, got, tt.want)
			}
			if !tt.wantErr {
				if spec := screenTestResultsView(tt.value).spec(); spec.ID != pipeline.PipelineID(tt.want) {
					t.Errorf("view %q spec ID = %q, want %q", tt.value, spec.ID, tt.want)
				}
			}
		})
	}
}

func TestRowResultsViewRejectsInvalidPipeline(t *testing.T) {
	defer func() {
		if err := recover(); fmt.Sprint(err) != `invalid ScreenTest table row pipeline: invalid ScreenTest results view "unknown"` {
			t.Errorf("rowResultsView panic = %v, want invalid pipeline error", err)
		}
	}()
	rowResultsView(map[string]any{screenTestPipelineQueryParam: "unknown"})
}

func TestScreenTestResultsViewSelector(t *testing.T) {
	req := httptest.NewRequest("GET", "/screen-test/domain/domain-a?tenant=default&pipeline=touchless-spec-testing&show_pre_reset_runs=true&page=2&sort=snst&dir=desc&filter_node=node-a", nil)
	selector := newScreenTestResultsViewSelector(req, screenTestResultsView(pipeline.PipelineTouchlessSpecTesting))
	if want := "/screen-test/domain/domain-a?filter_node=node-a&tenant=default"; selector.URL != want {
		t.Errorf("selector URL = %q, want %q", selector.URL, want)
	}
	wantValues := map[string]screenTestResultsView{
		"Touchless":                screenTestResultsViewTouchless,
		"Touchless spec (testing)": screenTestResultsView(pipeline.PipelineTouchlessSpecTesting),
		"Manual / Other":           screenTestResultsViewManual,
	}
	if len(selector.Choices) != len(wantValues) {
		t.Fatalf("selector choices = %d, want %d", len(selector.Choices), len(wantValues))
	}
	for _, choice := range selector.Choices {
		if choice.Value != wantValues[choice.Label] {
			t.Errorf("%s value = %q, want %q", choice.Label, choice.Value, wantValues[choice.Label])
		}
		if choice.Selected != (choice.Label == "Touchless spec (testing)") {
			t.Errorf("%s selected = %v", choice.Label, choice.Selected)
		}
	}
	selector.Choices[len(selector.Choices)-1].Help = "<b>Other runs</b>"
	for _, pattern := range []string{
		"templates/screen_test_domains_summary.html",
		"templates/screen_test_topology_detail*.html",
	} {
		t.Run(pattern, func(t *testing.T) {
			page, err := htmlutil.RenderTemplateBytes(req.Context(), templateFS, pattern, htmlutil.MapPage{"ResultsView": selector})
			if err != nil {
				t.Fatalf("render page with shared selector: %v", err)
			}
			body := strings.Join(strings.Fields(string(page)), " ")
			for _, want := range []string{
				`aria-label="ScreenTest results view"`,
				`id="results-view-help"`,
				`value="touchless-spec-testing" selected`,
				`hx-get="/screen-test/domain/domain-a?filter_node=node-a&amp;tenant=default"`,
				`&lt;b&gt;Other runs&lt;/b&gt;`,
			} {
				if count := strings.Count(body, want); count != 1 {
					t.Errorf("page contains %q %d times, want once", want, count)
				}
			}
		})
	}
}

func TestTopologyHistoryOptionsRunSelection(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
	now := time.Now().UTC().Truncate(time.Second)
	const nodeID = "dcn-selection-node"
	for i, fixture := range []struct {
		runID string
		tags  []string
	}{
		{"touchless", []string{pipeline.E2ETouchlessPipelineTag}},
		// Historic production runs carry an extra "main" tag and must stay in
		// the production view
		{"tagged-main", []string{pipeline.E2ETouchlessPipelineTag, "main"}},
		{"spec", []string{pipeline.E2ETouchlessSpecPipelineTag}},
		{"shared", []string{pipeline.E2ETouchlessPipelineTag, pipeline.E2ETouchlessSpecPipelineTag}},
		{"other", []string{"ad-hoc"}},
		{"manual", nil},
	} {
		orchestrationID := int64(i + 1)
		insertTaggedTestOrchestration(t, pool, ctx, orchestrationID, now, fixture.tags...)
		if err := history.Insert(ctx, pool, &history.ScreenTestHistory{
			OccurredAt: now, OrchestrationID: orchestrationID,
			DatacenterNodeID: ptr(nodeID), PhaseNumber: ptr(1), PhaseName: ptr("SNST"),
			TestKind: "screen_test_snst_phase", EventType: history.EventTypePassed,
			WorkflowID: "wf-" + fixture.runID, RunID: fixture.runID,
		}); err != nil {
			t.Fatalf("insert child history: %v", err)
		}
	}

	for _, tt := range []struct {
		view     screenTestResultsView
		wantRuns []string
	}{
		{screenTestResultsViewTouchless, []string{"shared", "tagged-main", "touchless"}},
		{screenTestResultsView(pipeline.PipelineTouchlessSpecTesting), []string{"shared", "spec"}},
		{screenTestResultsViewManual, []string{"manual", "other"}},
	} {
		for _, showPreReset := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/show_pre_reset=%t", tt.view, showPreReset), func(t *testing.T) {
				options := topologyHistoryOptions(tt.view, showPreReset)
				if want := tt.view != screenTestResultsViewManual && !showPreReset; options.ApplyResets != want {
					t.Errorf("ApplyResets = %t, want %t", options.ApplyResets, want)
				}
				if tt.view == screenTestResultsViewManual && len(options.ResetScopes) != 0 {
					t.Errorf("Manual / Other must not have reset scopes: %+v", options.ResetScopes)
				}
				statuses, err := history.GetLatestStatusesPerRun(ctx, pool, []string{nodeID}, options)
				if err != nil {
					t.Fatalf("GetLatestStatusesPerRun: %v", err)
				}
				var gotRuns []string
				for _, status := range statuses {
					gotRuns = append(gotRuns, status.RunID)
				}
				slices.Sort(gotRuns)
				if !slices.Equal(gotRuns, tt.wantRuns) {
					t.Errorf("runs = %v, want %v", gotRuns, tt.wantRuns)
				}
			})
		}
	}
}

func TestPhaseForEvent(t *testing.T) {
	tests := []struct {
		name      string
		testKind  string
		phaseName string
		want      pipeline.PhaseType
	}{
		{"dedicated snst", "screen_test_snst_phase", "", pipeline.PhaseSNST},
		{"dedicated mnst", "screen_test_mnst_phase", "", pipeline.PhaseMNST},
		{"dedicated fast in-domain", "screen_test_fast_in_domain_phase", "", pipeline.PhaseFastInDomain},
		{"dedicated mrst", "screen_test_multi_rack_screen_test", "", pipeline.PhaseMRST},
		{"dedicated fast cross-domain", "screen_test_fast_cross_domain_phase", "", pipeline.PhaseFastCrossDomain},
		{"dedicated wlst", "screen_test_wlst_phase", "", pipeline.PhaseWLST},
		{"screen.star snst", "screen_test_screen_snst_phase", "", pipeline.PhaseSNST},
		{"screen.star fast in-domain", "screen_test_screen_fast_in_domain_phase", "", pipeline.PhaseFastInDomain},
		{"screen.star fast cross-domain", "screen_test_screen_fast_cross_domain_phase", "", pipeline.PhaseFastCrossDomain},
		{"screen.star wlst", "screen_test_screen_wlst_phase", "", pipeline.PhaseWLST},
		{"example workload A", "screen_test_workload_screen_test_example_a_only", "", pipeline.PhaseWLST},
		{"example workload B", "screen_test_workload_screen_test_example_b_only", "", pipeline.PhaseWLST},
		{"bare snst", "SNST", "", pipeline.PhaseSNST},
		{"bare mnst", "MNST", "", pipeline.PhaseMNST},
		{"bare mrst", "MRST", "", pipeline.PhaseMRST},
		{"bare wlst", "WLST", "", pipeline.PhaseWLST},
		{"dedicated kind takes precedence", "screen_test_snst_phase", "WLST", pipeline.PhaseSNST},
		{"sequence snst", "screen_test_screentest_sequence", "SNST", pipeline.PhaseSNST},
		{"sequence mnst", "screen_test_screentest_sequence", "MNST", pipeline.PhaseMNST},
		{"sequence wlst", "screen_test_screentest_sequence", "WLST", pipeline.PhaseWLST},
		{"sequence fast in-domain", "screen_test_screentest_sequence", "FAST_IN_DOMAIN", pipeline.PhaseFastInDomain},
		{"sequence fast cross-domain", "screen_test_screentest_sequence", "FAST_CROSS_DOMAIN", pipeline.PhaseFastCrossDomain},
		{"sequence bookkeeping collection", "screen_test_screentest_sequence", "Collection", pipeline.PhaseNone},
		{"sequence bookkeeping housekeeping", "screen_test_screentest_sequence", "Housekeeping", pipeline.PhaseNone},
		{"sequence without phase", "screen_test_screentest_sequence", "", pipeline.PhaseNone},
		{"unknown kind unknown phase", "screen_test_debug_mrst_nccl_multinode", "Single Group", pipeline.PhaseNone},
		{"unrelated kind", "unrelated_kind", "", pipeline.PhaseNone},
		{"empty event", "", "", pipeline.PhaseNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := phaseForEvent(tt.testKind, tt.phaseName); got != tt.want {
				t.Errorf("phaseForEvent(%q, %q) = %q, want %q", tt.testKind, tt.phaseName, got, tt.want)
			}
		})
	}
}

func TestRollUpDomainPhase(t *testing.T) {
	tests := []struct {
		name     string
		counts   map[history.EventType]int
		total    int
		wantCell string
		wantRank int
	}{
		{"any failure dominates", map[history.EventType]int{history.EventTypeFailed: 2, history.EventTypeRunning: 1, history.EventTypePassed: 13}, 16, "fail 2", phaseRankFailed},
		{"running before partial", map[history.EventType]int{history.EventTypeRunning: 3, history.EventTypePassed: 13}, 16, "run 3", phaseRankRunning},
		{"all passed", map[history.EventType]int{history.EventTypePassed: 16}, 16, "pass", phaseRankPassed},
		{"partial pass", map[history.EventType]int{history.EventTypePassed: 13}, 16, "part 13/16", phaseRankPartial},
		{"canceled only", map[history.EventType]int{history.EventTypeCanceled: 4}, 16, "cxl 4", phaseRankRelaunch},
		{"skipped only", map[history.EventType]int{history.EventTypeSkipped: 2}, 16, "skip 2", phaseRankRelaunch},
		{"unknown marks burned attempts", map[history.EventType]int{history.EventTypeUnknown: 16}, 16, "unk 16", phaseRankRelaunch},
		{"canceled before unknown", map[history.EventType]int{history.EventTypeCanceled: 4, history.EventTypeUnknown: 12}, 16, "cxl 4", phaseRankRelaunch},
		{"no events", map[history.EventType]int{}, 16, "-", phaseRankNotStarted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cell := rollUpDomainPhase(tt.counts, tt.total)
			if got := cell.String(); got != tt.wantCell {
				t.Errorf("rollUpDomainPhase().String() = %q, want %q", got, tt.wantCell)
			}
			if cell.Rank != tt.wantRank {
				t.Errorf("rollUpDomainPhase() rank = %d, want %d", cell.Rank, tt.wantRank)
			}
		})
	}
}

// The topology-gating of handleDomainsSummary is covered alongside the other
// topology-backed handlers in TestTopologyGatedHandlersReturn404WhenTopologyUnavailable.

func TestDomainsSummaryCellFormatters(t *testing.T) {
	at := time.Date(2026, 7, 9, 15, 4, 5, 0, time.UTC)
	tests := []struct {
		name string
		got  string
		want string
	}{
		{"phase cell with badge", string(formatDomainPhaseCell(domainPhaseCell{Status: phaseCellFail, Count: 2})), `<nve-badge status="failed">fail 2</nve-badge>`},
		{"phase cell unknown badge", string(formatDomainPhaseCell(domainPhaseCell{Status: phaseCellUnk, Count: 16})), `<nve-badge status="unknown">unk 16</nve-badge>`},
		{"phase cell plain", string(formatDomainPhaseCell(domainPhaseCell{Status: phaseCellPart, Count: 3, Total: 16})), "part 3/16"},
		{"phase cell placeholder", string(formatDomainPhaseCell(domainPhaseCell{Status: phaseCellNone})), "-"},
		{"phase cell non-cell value", string(formatDomainPhaseCell(nil)), "-"},
		{"cleared nodes non-cell", string(formatDomainClearedNodesCell(nil)), "-"},
		{"time cell", string(formatTimeCell(at)), `<time-renderer timestamp="2026-07-09T15:04:05Z"></time-renderer>`},
		{"time cell missing", string(formatTimeCell(nil)), "-"},
		// A zero instant reaches the cell from any row that leaves a date
		// unset, such as a domain still in screen test on the burnup table.
		{"time cell zero instant", string(formatTimeCell(time.Time{})), "-"},
		{"cleared nodes with hostlist", string(formatDomainClearedNodesCell(domainClearedNodesCell{Cleared: 4, Total: 18, Hostlist: "gpu-rack-b151-T[01-04]"})), `<span nve-layout="row gap:sm align:vertical-center" style="min-width: 0"><span nve-text="code sm" style="flex: 0 0 auto">&nbsp;4/18</span><span nve-text="code sm truncate" style="min-width: 0">gpu-rack-b151-T[01-04]</span></span>`},
		{"cleared nodes without hostlist", string(formatDomainClearedNodesCell(domainClearedNodesCell{Cleared: 0, Total: 18})), `<span nve-text="code sm" style="flex: 0 0 auto">&nbsp;0/18</span>`},
		{"cleared nodes full-width count", string(formatDomainClearedNodesCell(domainClearedNodesCell{Cleared: 12, Total: 16})), `<span nve-text="code sm" style="flex: 0 0 auto">12/16</span>`},
		{"cleared nodes escapes hostlist", string(formatDomainClearedNodesCell(domainClearedNodesCell{Cleared: 1, Total: 1, Hostlist: "<node>"})), `<span nve-layout="row gap:sm align:vertical-center" style="min-width: 0"><span nve-text="code sm" style="flex: 0 0 auto">&nbsp;1/1</span><span nve-text="code sm truncate" style="min-width: 0">&lt;node&gt;</span></span>`},
		{"cleared nodes no-data sentinel", string(formatDomainClearedNodesCell("-")), "-"},
		{"copy cleared hostlist", copyDomainClearedNodesCell(domainClearedNodesCell{Cleared: 4, Total: 18, Hostlist: "gpu-rack-b151-T[01-04]"}), "gpu-rack-b151-T[01-04]"},
		{"copy empty hostlist is not copyable", copyDomainClearedNodesCell(domainClearedNodesCell{Cleared: 0, Total: 18}), ""},
		{"copy non-cell is not copyable", copyDomainClearedNodesCell("-"), ""},
		{"indicators empty", string(formatDomainIndicatorsCell(domainIndicatorsCell{})), "-"},
		{"indicators invalid", string(formatDomainIndicatorsCell(nil)), "-"},
		{"domain detail link", domainDetailHref("")(map[string]any{"domain": "domain/1"}), "/screen-test/domain/domain%2F1?pipeline=touchless"},
		{"domain detail link preserves history view", domainDetailHref("")(map[string]any{"domain": "domain/1", showPreResetRunsParam: true}), "/screen-test/domain/domain%2F1?pipeline=touchless&show_pre_reset_runs=true"},
		{"domain detail link preserves selected pipeline and history view", domainDetailHref("")(map[string]any{
			"domain":                     "domain/1",
			screenTestPipelineQueryParam: string(pipeline.PipelineTouchlessSpecTesting),
			showPreResetRunsParam:        true,
		}), "/screen-test/domain/domain%2F1?pipeline=touchless-spec-testing&show_pre_reset_runs=true"},
		{"domain detail link keeps the rendered tenant", domainDetailHref("tenant-a")(map[string]any{
			"domain":                     "domain/1",
			screenTestPipelineQueryParam: string(pipeline.PipelineTouchlessSpecTesting),
			showPreResetRunsParam:        true,
		}), "/screen-test/domain/domain%2F1?pipeline=touchless-spec-testing&show_pre_reset_runs=true&tenant=tenant-a"},
		{"domain detail link escapes the tenant", domainDetailHref("tenant&one")(map[string]any{"domain": "domain-a"}), "/screen-test/domain/domain-a?pipeline=touchless&tenant=tenant%26one"},
		{"domain detail link missing", domainDetailHref("default")(map[string]any{}), ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("got %q, want %q", tt.got, tt.want)
			}
		})
	}
}

// oldDepartedHistoryAge is far outside any recency window elsewhere in the
// module, so a departed domain carrying only history this old proves the
// summary keeps domains for as long as their results exist.
const oldDepartedHistoryAge = 90 * 24 * time.Hour

func TestDomainIndicatorsSeparateUnits(t *testing.T) {
	cell := domainIndicatorsCell{
		Notifications:     pipelineNotificationSummary{DomainActions: 1, RackActions: 2},
		Overrides:         []pipeline.PipelineDomainThresholdOverride{{Phase: pipeline.PhaseMRST, MinNodes: 10}},
		NotificationsPath: "/screen-test/domain/domain-a?pipeline=touchless-spec-testing&tab=action-notifications",
		RackActionsPath:   "/screen-test/domain/domain-a?pipeline=touchless-spec-testing&tab=topology-status",
		OverridesPath:     "/screen-test/domain/domain-a?pipeline=touchless-spec-testing&tab=threshold-overrides",
	}
	if count := domainIndicatorCount(cell); count != 3 {
		t.Fatalf("sort count = %d, want 3 open actions", count)
	}
	html := string(formatDomainIndicatorsCell(cell))
	for _, want := range []string{
		`color="yellow-amber"`, `color="blue-cobalt"`, `color="gray-slate"`, "Domain actions: 1", "Rack actions: 2", "MRST · 10",
		`data-topology-indicator-url="/screen-test/domain/domain-a?pipeline=touchless-spec-testing&amp;tab=action-notifications"`,
		`data-topology-indicator-url="/screen-test/domain/domain-a?pipeline=touchless-spec-testing&amp;tab=topology-status"`,
		`data-topology-indicator-url="/screen-test/domain/domain-a?pipeline=touchless-spec-testing&amp;tab=threshold-overrides"`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("indicators missing %q: %s", want, html)
		}
	}
	if strings.Contains(html, "Affected nodes") {
		t.Errorf("indicators include removed affected nodes metric: %s", html)
	}
	if got := strings.Count(html, `name="exclamation-triangle"`); got != 2 {
		t.Errorf("got %d notification exclamation icons, want 2 (Domain and Rack only)", got)
	}
	if got := strings.Count(html, `<nve-button `); got != 3 {
		t.Errorf("got %d indicator buttons, want 3 independent actions", got)
	}
	if strings.Contains(html, "<a ") {
		t.Error("indicator actions must not add inline anchors")
	}
}

func TestGetDomainsSummaryData(t *testing.T) {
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
			WorkflowID:       "wf",
			RunID:            fmt.Sprintf("touchless-child-%d", orchestrationID),
		}
		if phaseName != "" {
			rec.PhaseName = &phaseName
		}
		if err := history.Insert(ctx, pool, rec); err != nil {
			t.Fatalf("failed to insert history record: %v", err)
		}
	}

	insert(t, "n1", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-4*time.Hour), 1)
	insert(t, "n2", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-4*time.Hour), 2)
	insert(t, "n1", "screen_test_multi_rack_screen_test", "", history.EventTypeFailed, now.Add(-2*time.Hour), 3)
	insert(t, "n2", "screen_test_multi_rack_screen_test", "", history.EventTypePassed, now.Add(-2*time.Hour), 4)
	// dom2: n3 has an older v2 MNST failure superseded by a newer v3 MNST pass;
	// n4 has no MNST evidence -> MNST rolls up to "part 1/2".
	insert(t, "n3", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-3*time.Hour), 5)
	insert(t, "n4", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-3*time.Hour), 6)
	insert(t, "n3", "screen_test_mnst_phase", "", history.EventTypeFailed, now.Add(-2*time.Hour), 7)
	insert(t, "n3", "screen_test_screentest_sequence", "MNST", history.EventTypePassed, now.Add(-1*time.Hour), 8)
	// Sequence bookkeeping is activity but not phase evidence.
	insert(t, "n4", "screen_test_screentest_sequence", "WLST", history.EventTypePassed, now.Add(-1*time.Hour), 9)
	insert(t, "n4", "screen_test_screentest_sequence", "Housekeeping", history.EventTypeFailed, now.Add(-30*time.Minute), 10)
	// dom3 left the topology; history for either host keeps the whole domain
	// visible, including the other host's much older failure.
	insert(t, "n5", "screen_test_workload_screen_test_example_a_only", "", history.EventTypePassed, now.Add(-24*time.Hour), 11)
	insert(t, "n6", "screen_test_workload_screen_test_example_a_only", "", history.EventTypeFailed, now.Add(-oldDepartedHistoryAge), 12)
	// dom4 also left, and its only history is months old. On a validation
	// cluster most domains look like this once their racks rotate out, and
	// they must stay on the page.
	insert(t, "n7", "screen_test_workload_screen_test_example_a_only", "", history.EventTypePassed, now.Add(-oldDepartedHistoryAge), 13)
	// mgmt1 is outside the rack naming scheme; its recent history must be
	// skipped without erroring or adding a row.
	insert(t, "mgmt1", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-24*time.Hour), 14)
	// A newer manual failure must not replace the touchless SNST result or its
	// last-activity timestamp on the pipeline summary.
	manualHostname := "n1"
	manualNodeID := "dcn-" + manualHostname
	if err := history.Insert(ctx, pool, &history.ScreenTestHistory{
		OccurredAt:       now,
		OrchestrationID:  15,
		Hostname:         &manualHostname,
		DatacenterNodeID: &manualNodeID,
		TestKind:         "screen_test_snst_phase",
		EventType:        history.EventTypeFailed,
		WorkflowID:       "wf-manual",
		RunID:            "manual-run",
	}); err != nil {
		t.Fatalf("failed to insert manual history record: %v", err)
	}
	// Recent manual history for a host outside the current topology must not
	// create an otherwise empty departed-domain row.
	manualDepartedHostname := "n8"
	manualDepartedNodeID := "dcn-" + manualDepartedHostname
	if err := history.Insert(ctx, pool, &history.ScreenTestHistory{
		OccurredAt:       now,
		OrchestrationID:  16,
		Hostname:         &manualDepartedHostname,
		DatacenterNodeID: &manualDepartedNodeID,
		TestKind:         "screen_test_snst_phase",
		EventType:        history.EventTypePassed,
		WorkflowID:       "wf-manual-departed",
		RunID:            "manual-run-departed",
	}); err != nil {
		t.Fatalf("failed to insert departed manual history record: %v", err)
	}
	notificationModule := &Module{pool: pool, slackDirectSender: &fakeSlackDirectSender{}}
	if err := notificationModule.sendPipelineNotification(ctx, sendPipelineNotificationArgs{
		Channel:         "test-channel",
		Status:          "NEEDS_ACTION",
		ScriptName:      pipeline.TouchlessPipelineScriptName,
		EntrypointName:  pipeline.TouchlessPipelineEntrypointName,
		PipelineRunID:   1,
		Phase:           "MNST",
		TestName:        "test",
		NodeHostnames:   []string{"n1"},
		Reason:          "manual review required",
		Action:          "Review the result.",
		NotificationKey: "failure-cap:MNST:test:dom1",
		DomainName:      "dom1",
	}); err != nil {
		t.Fatalf("failed to send pipeline notification: %v", err)
	}
	if err := notificationModule.sendPipelineNotification(ctx, sendPipelineNotificationArgs{
		Channel:         "test-channel",
		Status:          "NEEDS_ACTION",
		ScriptName:      pipeline.TouchlessPipelineScriptName,
		EntrypointName:  pipeline.TouchlessPipelineEntrypointName,
		PipelineRunID:   2,
		Phase:           "SNST",
		TestName:        "test",
		NodeHostnames:   []string{"n1"},
		Reason:          "rack review required",
		Action:          "Review the rack result.",
		NotificationKey: "failure-cap:SNST:test:dom1:dom1",
		DomainName:      "dom1",
		RackName:        "dom1",
	}); err != nil {
		t.Fatalf("failed to send rack pipeline notification: %v", err)
	}

	for _, scope := range []struct{ domain, rack string }{
		{"dom1", "removed-rack"},
		{"dom2", "dom1"},
		{"dom3", "departed-rack"},
	} {
		if err := notificationModule.sendPipelineNotification(ctx, sendPipelineNotificationArgs{
			Channel: "test-channel", Status: "NEEDS_ACTION",
			ScriptName: pipeline.TouchlessPipelineScriptName, EntrypointName: pipeline.TouchlessPipelineEntrypointName,
			PipelineRunID: 3, Phase: "MRST", TestName: "test", NodeHostnames: []string{"n1"},
			NotificationKey: scope.domain + ":" + scope.rack, DomainName: scope.domain, RackName: scope.rack,
			Reason: "Rack requires review",
		}); err != nil {
			t.Fatalf("send orphan rack notification: %v", err)
		}
	}
	dom1BlockA := topology.NewBlock(0, "dom1-a", "", []string{"n1", "fake00001", "fake00002"})
	dom1BlockA.DomainName = "dom1"
	// n1 repeats in a second block; it must count once in dom1's totals
	// (a duplicate would turn MRST "fail 1" into "fail 2").
	dom1BlockB := topology.NewBlock(1, "dom1-b", "", []string{"n2", "n1"})
	dom1BlockB.DomainName = "dom1"
	dom2Block := topology.NewBlock(2, "dom2", "", []string{"n3", "n4"})
	dom2Block.DomainName = "dom2"
	managementBlock := topology.NewBlock(3, "management", "", []string{"mgmt1"})

	registry := newMockNodeRegistryProvider()
	for _, hostname := range []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8"} {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}

	blocks := []*topology.Block{
		dom1BlockA,
		dom1BlockB,
		dom2Block,
		managementBlock,
	}
	departedDomainNameByHost := map[string]string{"n5": "dom3", "n6": "dom3", "n7": "dom4", "n8": "dom5"}
	module := &Module{
		logger: slogt.New(t),
		pool:   pool,
		topologyProvider: &mockTopologyProvider{
			topology:         &topology.Topology{Blocks: blocks},
			domainNameByHost: departedDomainNameByHost,
		},
		nodeRegistryProvider: registry,
	}
	// the overrides below are writes, which need the pipelines registered
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain},
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineSpecScope(), pipeline.E2ETouchlessSpecPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	if _, err := pipeline.CreatePipelineDomainThresholdOverride(ctx, pool, "operator@example.com", pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:          pipeline.TouchlessPipelineScope(),
		DomainName:     "dom1",
		Phases:         []pipeline.PhaseType{pipeline.PhaseMNST, pipeline.PhaseMRST},
		MinNodes:       1,
		OverrideReason: "approved reduced cohort",
		CreatedAt:      now,
	}); err != nil {
		t.Fatalf("create production threshold overrides: %v", err)
	}

	t.Run("override indicators follow the selected pipeline", func(t *testing.T) {
		if _, err := pipeline.CreatePipelineDomainThresholdOverride(ctx, pool, "operator@example.com", pipeline.CreatePipelineDomainThresholdOverrideArgs{
			Scope: pipeline.TouchlessPipelineSpecScope(), DomainName: "dom1",
			Phases: []pipeline.PhaseType{pipeline.PhaseMRST}, MinNodes: 2, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		for _, view := range []screenTestResultsView{screenTestResultsView(pipeline.PipelineTouchlessSpecTesting), screenTestResultsViewManual} {
			data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{"pipeline": string(view), "domain": "dom1"}})
			if err != nil || len(data.Rows) != 1 {
				t.Fatalf("get summary for %s: %+v, %v", view, data, err)
			}
			row := data.Rows[0].(map[string]any)
			cell := row["notifications"].(domainIndicatorsCell)
			if cell.Notifications.totalOpen() != 0 {
				t.Errorf("%s contains another pipeline's notifications: %+v", view, cell.Notifications)
			}
			if view == screenTestResultsViewManual {
				if len(cell.Overrides) != 0 {
					t.Error("manual view contains threshold overrides")
				}
			} else {
				wantScope := pipeline.TouchlessPipelineSpecScope()
				if len(cell.Overrides) != 1 || cell.Overrides[0].Phase != pipeline.PhaseMRST || cell.Overrides[0].EntrypointName != wantScope.EntrypointName {
					t.Errorf("%s overrides = %+v, want only its own override", view, cell.Overrides)
				}
				if !strings.Contains(cell.OverridesPath, "pipeline="+string(view)) {
					t.Errorf("override path lost pipeline: %s", cell.OverridesPath)
				}
			}
		}
	})
	data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
	if err != nil {
		t.Fatalf("getDomainsSummaryData failed: %v", err)
	}
	wantRows := []map[string]any{
		{"domain": "dom1", "in_cluster": "yes", "healthy": "-", "snst": "pass", "mnst": "-", "mrst": "fail 1", "wlst": "-", "last_activity": now.Add(-2 * time.Hour), "notifications": "Domain actions: 1; Rack actions: 1; MNST override (min 1); MRST override (min 1)"},
		{"domain": "dom2", "in_cluster": "yes", "healthy": "-", "snst": "pass", "mnst": "part 1/2", "mrst": "-", "wlst": "part 1/2", "last_activity": now.Add(-30 * time.Minute), "notifications": "-"},
		// dom3 and dom4 have no topology block; dom4's history is months old
		// and it still gets a row.
		{"domain": "dom3", "in_cluster": "no", "healthy": "-", "snst": "-", "mnst": "-", "mrst": "-", "wlst": "fail 1", "last_activity": now.Add(-24 * time.Hour), "notifications": "-"},
		{"domain": "dom4", "in_cluster": "no", "healthy": "-", "snst": "-", "mnst": "-", "mrst": "-", "wlst": "pass", "last_activity": now.Add(-oldDepartedHistoryAge), "notifications": "-"},
	}
	if data.TotalItems != len(wantRows) || len(data.Rows) != len(wantRows) {
		t.Fatalf("got total %d and %d rows, want %d", data.TotalItems, len(data.Rows), len(wantRows))
	}
	equal := func(got, want any) bool {
		if wantTime, ok := want.(time.Time); ok {
			gotTime, ok := got.(time.Time)
			return ok && gotTime.Equal(wantTime)
		}
		// Phase cells are structs; compare display text so the expected rows
		// stay readable and keep pinning the wording.
		if cell, ok := got.(fmt.Stringer); ok {
			return cell.String() == want
		}
		return got == want
	}
	for i, want := range wantRows {
		row, ok := data.Rows[i].(map[string]any)
		if !ok {
			t.Fatalf("row %d is not a map: %T", i, data.Rows[i])
		}
		for field, wantValue := range want {
			if got := row[field]; !equal(got, wantValue) {
				t.Errorf("row %d field %q = %v, want %v", i, field, got, wantValue)
			}
		}
	}

	// Phase columns sort on the severity rank the roll-up put in the cell, not
	// on its display text: "fail 1" must outrank "part 1/2", which outranks the
	// never-started "-", even though those strings sort the other way.
	t.Run("phase column sort uses severity rank", func(t *testing.T) {
		tests := []struct {
			column string
			want   []string
		}{
			// dom3 failed WLST, dom2 is partway through it, dom1 never ran it,
			// dom4 passed it.
			{"wlst", []string{"dom3", "dom2", "dom1", "dom4"}},
			// Only dom1 has an MRST result; the other three tie and fall back to name.
			{"mrst", []string{"dom1", "dom2", "dom3", "dom4"}},
		}
		for _, tt := range tests {
			t.Run(tt.column, func(t *testing.T) {
				sorted, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{
					Page: 1, PageSize: 50, SortColumn: tt.column, SortDir: htmlutil.SortAsc, Filters: map[string]string{},
				})
				if err != nil {
					t.Fatalf("getDomainsSummaryData failed: %v", err)
				}
				var got []string
				for _, r := range sorted.Rows {
					got = append(got, r.(map[string]any)["domain"].(string))
				}
				if !slices.Equal(got, tt.want) {
					t.Errorf("sorted by %s = %v, want %v", tt.column, got, tt.want)
				}
			})
		}
	})

	t.Run("domain filter", func(t *testing.T) {
		tests := []struct {
			name        string
			filter      string
			wantDomains map[string]bool
		}{
			{"plain text", "dom1", map[string]bool{"dom1": true}},
			{"case insensitive", "DOM1", map[string]bool{"dom1": true}},
			{"SLURM range", "dom[1-3]", map[string]bool{"dom1": true, "dom2": true, "dom3": true}},
			{"SLURM list", "dom1,dom3", map[string]bool{"dom1": true, "dom3": true}},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				filtered, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{"domain": tt.filter}})
				if err != nil {
					t.Fatalf("getDomainsSummaryData(%q) failed: %v", tt.filter, err)
				}
				if filtered.TotalItems != len(tt.wantDomains) {
					t.Fatalf("filter %q: got %d domains, want %d", tt.filter, filtered.TotalItems, len(tt.wantDomains))
				}
				for _, item := range filtered.Rows {
					row := item.(map[string]any)
					domain := row["domain"].(string)
					if !tt.wantDomains[domain] {
						t.Errorf("filter %q unexpectedly returned domain %q", tt.filter, domain)
					}
				}
			})
		}
	})

	t.Run("domain filter expansion limit", func(t *testing.T) {
		filter := fmt.Sprintf("dom[0000-%04d]", slurmutil.MaxNodeListExpansion)
		_, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{"domain": filter}})
		if err == nil {
			t.Fatal("expected an expansion limit error")
		}
		var expansionErr *slurmutil.NodeListExpansionError
		if !errors.As(err, &expansionErr) {
			t.Fatalf("error = %T, want *slurmutil.NodeListExpansionError", err)
		}
	})

	t.Run("in cluster filter separates topology and departed domains", func(t *testing.T) {
		tests := []struct {
			filter string
			want   []string
		}{
			{"yes", []string{"dom1", "dom2"}},
			{"no", []string{"dom3", "dom4"}},
		}
		for _, tt := range tests {
			t.Run(tt.filter, func(t *testing.T) {
				filtered, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{"in_cluster": tt.filter}})
				if err != nil {
					t.Fatalf("getDomainsSummaryData failed: %v", err)
				}
				var got []string
				for _, r := range filtered.Rows {
					got = append(got, r.(map[string]any)["domain"].(string))
				}
				if filtered.TotalItems != len(tt.want) || !slices.Equal(got, tt.want) {
					t.Errorf("in_cluster=%s = %v (total %d), want %v", tt.filter, got, filtered.TotalItems, tt.want)
				}
			})
		}
	})

	t.Run("departed domain filter", func(t *testing.T) {
		filtered, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{"domain": "dom3"}})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		if filtered.TotalItems != 1 {
			t.Fatalf("expected 1 filtered domain, got %d", filtered.TotalItems)
		}
		if row := filtered.Rows[0].(map[string]any); row["domain"] != "dom3" {
			t.Errorf("filtered row = %v, want dom3", row["domain"])
		}
	})

	t.Run("rack naming not configured drops departed domains", func(t *testing.T) {
		notConfigured := &Module{
			logger: slogt.New(t),
			pool:   pool,
			topologyProvider: &mockTopologyProvider{
				topology:                &topology.Topology{Blocks: blocks},
				domainNameNotConfigured: true,
			},
			nodeRegistryProvider: registry,
		}
		data, err := notConfigured.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		if data.TotalItems != 2 {
			t.Fatalf("expected 2 topology domains, got %d", data.TotalItems)
		}
	})

	t.Run("pipeline reset clears phase progress", func(t *testing.T) {
		scope := pipeline.TouchlessPipelineScope()
		if _, err := pool.Exec(ctx, `
			INSERT INTO screentest_pipeline_resets
				(tenant_uuid, script_name, entrypoint_name, datacenter_node_id, created_by, reset_at)
			VALUES
				(@tenant_uuid, @script_name, @entrypoint_name, 'dcn-n9', 'test', @reset_at),
				(@tenant_uuid, @script_name, @entrypoint_name, 'dcn-n10', 'test', @reset_at)`,
			pgx.NamedArgs{
				"tenant_uuid":     tenant.DefaultTenantUUID,
				"script_name":     scope.ScriptName,
				"entrypoint_name": scope.EntrypointName,
				"reset_at":        now.Add(-time.Hour),
			}); err != nil {
			t.Fatalf("insert pipeline resets: %v", err)
		}

		insert(t, "n9", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-2*time.Hour), 101)
		insert(t, "n10", "screen_test_snst_phase", "", history.EventTypePassed, now.Add(-2*time.Hour), 102)
		insert(t, "n9", "screen_test_multi_rack_screen_test", "", history.EventTypeFailed, now.Add(-2*time.Hour), 103)

		resetRegistry := newMockNodeRegistryProvider()
		resetRegistry.AddNode("", "n9", "dcn-n9")
		resetRegistry.AddNode("", "n10", "dcn-n10")
		resetBlock := topology.NewBlock(0, "reset-domain", "", []string{"n9", "n10"})
		resetBlock.DomainName = "reset-domain"
		resetModule := &Module{
			logger:               slogt.New(t),
			pool:                 pool,
			topologyProvider:     &mockTopologyProvider{topology: &topology.Topology{Blocks: []*topology.Block{resetBlock}}},
			nodeRegistryProvider: resetRegistry,
		}

		resetData, err := resetModule.getDomainsSummaryData(ctx, htmlutil.TableRequest{
			Page: 1, PageSize: 50, Filters: map[string]string{
				"domain":                     "reset-domain",
				screenTestPipelineQueryParam: string(screenTestResultsViewTouchless),
			},
		})
		if err != nil {
			t.Fatalf("getDomainsSummaryData after reset failed: %v", err)
		}
		if len(resetData.Rows) != 1 {
			t.Fatalf("got %d rows after reset, want dom1", len(resetData.Rows))
		}
		row := resetData.Rows[0].(map[string]any)
		for phase, want := range map[string]string{"snst": "-", "mrst": "-"} {
			cell, ok := row[phase].(fmt.Stringer)
			if !ok || cell.String() != want {
				t.Errorf("%s after reset = %v, want %s", phase, row[phase], want)
			}
		}

		preResetData, err := resetModule.getDomainsSummaryData(ctx, htmlutil.TableRequest{
			Page: 1, PageSize: 50, Filters: map[string]string{
				"domain":                     "reset-domain",
				screenTestPipelineQueryParam: string(screenTestResultsViewTouchless),
				showPreResetRunsParam:        "true",
			},
		})
		if err != nil {
			t.Fatalf("getDomainsSummaryData with pre-reset runs failed: %v", err)
		}
		preResetRow := preResetData.Rows[0].(map[string]any)
		for phase, want := range map[string]string{"snst": "pass", "mrst": "fail 1"} {
			cell, ok := preResetRow[phase].(fmt.Stringer)
			if !ok || cell.String() != want {
				t.Errorf("%s with pre-reset runs = %v, want %s", phase, preResetRow[phase], want)
			}
		}
	})
}

func TestDomainPagesUseHierarchyMembership(t *testing.T) {
	tests := []struct {
		name                  string
		locations             []topology.NodeLocation
		providerBlockDomain   string
		wantHostnamesByDomain map[string][]string
	}{
		{
			name: "flat topology keeps domain and rack membership equal",
			locations: []topology.NodeLocation{
				{NodeName: "rack-a-node-01", DomainName: "rack-a", RackName: "rack-a"},
				{NodeName: "rack-a-node-02", DomainName: "rack-a", RackName: "rack-a"},
			},
			providerBlockDomain: "rack-a",
			wantHostnamesByDomain: map[string][]string{
				"rack-a": {"rack-a-node-01", "rack-a-node-02"},
			},
		},
		{
			name: "hierarchical topology ignores legacy mixed block membership",
			locations: []topology.NodeLocation{
				{NodeName: "domain-a-rack-01-node-01", DomainName: "domain-a", RackName: "rack-01"},
				{NodeName: "domain-b-rack-01-node-01", DomainName: "domain-b", RackName: "rack-01"},
			},
			// This matches the legacy first-host enrichment that would
			// misclassify domain-b's node if a page grouped from blocks.
			providerBlockDomain: "domain-a",
			wantHostnamesByDomain: map[string][]string{
				"domain-a": {"domain-a-rack-01-node-01"},
				"domain-b": {"domain-b-rack-01-node-01"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := dbtest.NewMaestroTestDB(t)
			ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
			hierarchy, err := topology.NewHierarchy(tt.locations)
			if err != nil {
				t.Fatalf("NewHierarchy() error = %v", err)
			}

			hostnames := make([]string, 0, len(tt.locations))
			registry := newMockNodeRegistryProvider()
			for _, location := range tt.locations {
				hostnames = append(hostnames, location.NodeName)
				registry.AddNode("", location.NodeName, "dcn-"+location.NodeName)
			}
			providerBlock := topology.NewBlock(0, "provider-block", "", hostnames)
			providerBlock.DomainName = tt.providerBlockDomain
			module := &Module{
				logger: slogt.New(t),
				pool:   pool,
				topologyProvider: &mockTopologyProvider{
					topology:  &topology.Topology{Blocks: []*topology.Block{providerBlock}},
					hierarchy: hierarchy,
				},
				nodeRegistryProvider: registry,
			}

			data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
			if err != nil {
				t.Fatalf("getDomainsSummaryData() error = %v", err)
			}
			gotDomains := make([]string, 0, len(data.Rows))
			for _, rawRow := range data.Rows {
				gotDomains = append(gotDomains, rawRow.(map[string]any)["domain"].(string))
			}
			wantDomains := make([]string, 0, len(tt.wantHostnamesByDomain))
			for domain := range tt.wantHostnamesByDomain {
				wantDomains = append(wantDomains, domain)
			}
			slices.Sort(wantDomains)
			if !slices.Equal(gotDomains, wantDomains) {
				t.Fatalf("domains = %v, want %v", gotDomains, wantDomains)
			}

			for domain, wantHostnames := range tt.wantHostnamesByDomain {
				domainHostnames, err := module.domainHostnames(ctx, domain)
				if err != nil {
					t.Fatalf("domainHostnames(%q) error = %v", domain, err)
				}
				if !slices.Equal(domainHostnames, wantHostnames) {
					t.Errorf("domainHostnames(%q) = %v, want %v", domain, domainHostnames, wantHostnames)
				}
			}
		})
	}
}

// domainSummaryPhaseColumns unions the touchless-live scope's phases with the
// spec-only phases, and marks the spec-only columns HiddenByDefault directly
// on each element (not via a separate boundary index). Each spec-only phase is
// anchored after its predecessor in the spec's own registered order -- so
// FAST_IN_DOMAIN/FAST_CROSS_DOMAIN land between MRST and WLST -- rather than
// appended after every touchless phase, so the columns reflect actual test
// sequence. Pin the exact shape here so a future registry change has to touch
// this assertion deliberately
func TestDomainSummaryPhaseColumnsUnionsSpecPhases(t *testing.T) {
	columns, err := domainSummaryPhaseColumns()
	if err != nil {
		t.Fatalf("domainSummaryPhaseColumns() error = %v", err)
	}
	want := []domainSummaryPhaseColumn{
		{Phase: pipeline.PhaseSNST, HiddenByDefault: false},
		{Phase: pipeline.PhaseFastInRack, HiddenByDefault: true},
		{Phase: pipeline.PhaseMNST, HiddenByDefault: false},
		{Phase: pipeline.PhaseMRST, HiddenByDefault: false},
		{Phase: pipeline.PhaseFastInDomain, HiddenByDefault: true},
		{Phase: pipeline.PhaseFastCrossDomain, HiddenByDefault: true},
		{Phase: pipeline.PhaseWLST, HiddenByDefault: false},
	}
	if len(columns) != len(want) {
		t.Fatalf("got %d columns, want %d: %+v", len(columns), len(want), columns)
	}
	for i, w := range want {
		if columns[i] != w {
			t.Errorf("column %d = %+v, want %+v", i, columns[i], w)
		}
	}
}

func TestGetDomainsSummaryDataSpecViewRendersFastPhaseEvents(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})

	now := time.Now().UTC().Truncate(time.Second)
	insert := func(t *testing.T, hostname, testKind string, eventType history.EventType, occurredAt time.Time, orchestrationID int64) {
		t.Helper()
		insertTaggedTestOrchestration(t, pool, ctx, orchestrationID, occurredAt, pipeline.E2ETouchlessSpecPipelineTag)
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

	insert(t, "n1", "screen_test_fast_cross_domain_phase", history.EventTypePassed, now.Add(-1*time.Hour), 1)

	block := topology.NewBlock(0, "dom1", "", []string{"n1"})
	block.DomainName = "dom1"
	registry := newMockNodeRegistryProvider()
	registry.AddNode("", "n1", "dcn-n1")
	module := &Module{
		logger: slogt.New(t),
		pool:   pool,
		topologyProvider: &mockTopologyProvider{
			topology: &topology.Topology{Blocks: []*topology.Block{block}},
		},
		nodeRegistryProvider: registry,
	}

	data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{
		Page: 1, PageSize: 50, Filters: map[string]string{screenTestPipelineQueryParam: string(pipeline.PipelineTouchlessSpecTesting)},
	})
	if err != nil {
		t.Fatalf("getDomainsSummaryData failed: %v", err)
	}
	if data.TotalItems != 1 {
		t.Fatalf("got %d rows, want 1", data.TotalItems)
	}
	row, ok := data.Rows[0].(map[string]any)
	if !ok {
		t.Fatalf("row is not a map: %T", data.Rows[0])
	}
	if got := row["snst"].(fmt.Stringer).String(); got != "-" {
		t.Errorf("SNST = %q, want -", got)
	}
	if got := row["fast_cross_domain"].(fmt.Stringer).String(); got != "pass" {
		t.Errorf("FAST_CROSS_DOMAIN = %q, want pass", got)
	}
}

func TestDomainsSummaryHealth(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})

	// dom1 gets pipeline state below; dom2 is registered but never touched by
	// the pipeline, pinning the per-domain "no data" sentinel.
	hostnames := []string{"gpu-rack-b151-T01", "gpu-rack-b151-T02"}
	untouchedHostnames := []string{"gpu-rack-b152-T01", "gpu-rack-b152-T02"}
	registry := newMockNodeRegistryProvider()
	for _, hostname := range append(append([]string{}, hostnames...), untouchedHostnames...) {
		registry.AddNode("", hostname, "dcn-"+hostname)
	}
	domainBlock := topology.NewBlock(0, "dom1", "", hostnames)
	domainBlock.DomainName = "dom1"
	untouchedBlock := topology.NewBlock(1, "dom2", "", untouchedHostnames)
	untouchedBlock.DomainName = "dom2"

	module := &Module{
		logger:               slogt.New(t),
		pool:                 pool,
		topologyProvider:     &mockTopologyProvider{topology: &topology.Topology{Blocks: []*topology.Block{domainBlock, untouchedBlock}}},
		nodeRegistryProvider: registry,
	}

	rowByDomain := func(t *testing.T, data htmlutil.TableData) map[string]map[string]any {
		t.Helper()
		// Both fixture domains must always be present: iterating subtests would
		// otherwise pass vacuously if a regression dropped rows entirely.
		if len(data.Rows) != 2 {
			t.Fatalf("expected 2 domain rows, got %d", len(data.Rows))
		}
		rows := make(map[string]map[string]any, len(data.Rows))
		for _, r := range data.Rows {
			row := r.(map[string]any)
			rows[row["domain"].(string)] = row
		}
		return rows
	}

	t.Run("no pipeline state renders as no data", func(t *testing.T) {
		data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		for domain, row := range rowByDomain(t, data) {
			if got := row["healthy"]; got != "-" {
				t.Errorf("%s: healthy = %v, want -", domain, got)
			}
			if _, exists := row["healthy_nodes"]; exists {
				t.Errorf("%s: obsolete healthy_nodes field is still present", domain)
			}
		}
	})

	// One graduated node and one routed to breakfix, written through the real
	// pipeline write path (the same code apply_node_transition dispatches to),
	// under the touchless pipeline scope. Only the script_workflow_runs anchor
	// has no exported helper.
	var scriptRunID int64
	if scanErr := pool.QueryRow(ctx, `
		INSERT INTO script_workflow_runs (tenant_uuid, workflow_id, run_id, script_name, script_sha256, started_at, status, indexed_by_version)
		VALUES (@tenant_uuid, 'ti-screen-test-domains-summary', 'run-1', @script_name, 'test', NOW(), 'COMPLETED', 1)
		RETURNING id
	`, pgx.NamedArgs{
		"tenant_uuid": tenant.DefaultTenantUUID,
		"script_name": pipeline.TouchlessPipelineScriptName,
	}).Scan(&scriptRunID); scanErr != nil {
		t.Fatalf("failed to insert script workflow run: %v", scanErr)
	}
	run, err := pipeline.GetOrCreatePipelineRun(ctx, pool, pipeline.GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: scriptRunID,
		Scope:               pipeline.TouchlessPipelineScope(),
	})
	if err != nil {
		t.Fatalf("failed to create pipeline run: %v", err)
	}
	for _, node := range []struct {
		hostname   string
		transition pipeline.NodeTransitionType
		phase      pipeline.PhaseType
		status     pipeline.PhaseStatusType
	}{
		{"gpu-rack-b151-T01", pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseNone, pipeline.PhaseStatusPassed},
		{"gpu-rack-b151-T02", pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseMNST, pipeline.PhaseStatusFailed},
	} {
		hostname := node.hostname
		if _, _, applyErr := pipeline.ApplyNodeTransition(ctx, pool,
			pipeline.NodeTransitionArgs{
				PipelineRunID:    run.ID,
				DatacenterNodeID: "dcn-" + node.hostname,
				Hostname:         &hostname,
				TransitionType:   node.transition,
				Phase:            node.phase,
				ReasonCode:       pipeline.ReasonCodeNone,
			},
			pipeline.NodeStateArgs{
				DatacenterNodeID:   "dcn-" + node.hostname,
				Hostname:           &hostname,
				CurrentPhase:       node.phase,
				CurrentPhaseStatus: node.status,
				NextStep:           pipeline.PhaseNone,
			}); applyErr != nil {
			t.Fatalf("failed to apply pipeline transition for %s: %v", node.hostname, applyErr)
		}
	}

	data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
	if err != nil {
		t.Fatalf("getDomainsSummaryData failed: %v", err)
	}
	rows := rowByDomain(t, data)
	wantClearedNodes := domainClearedNodesCell{Cleared: 1, Total: 2, Hostlist: "gpu-rack-b151-T01"}
	if got := rows["dom1"]["healthy"]; got != wantClearedNodes {
		t.Errorf("dom1 healthy = %v, want %v", got, wantClearedNodes)
	}
	if _, exists := rows["dom1"]["healthy_nodes"]; exists {
		t.Error("dom1 still has the obsolete healthy_nodes field")
	}
	// The untouched domain must keep "no data" even though dom1 has pipeline
	// state on the same page — the sentinel is per domain, not per page.
	if got := rows["dom2"]["healthy"]; got != "-" {
		t.Errorf("dom2 healthy = %v, want -", got)
	}
	// dom1 mixes a graduated node with one routed to breakfix; the worst
	// verdict wins, so one node still in breakfix holds the whole domain back.
	if got := rows["dom1"]["prod_ready"]; got != string(pipeline.ProdReadinessNotReady) {
		t.Errorf("dom1 prod_ready = %v, want %v", got, pipeline.ProdReadinessNotReady)
	}
	if got := rows["dom2"]["prod_ready"]; got != prodReadyNotStarted {
		t.Errorf("dom2 prod_ready = %v, want %v", got, prodReadyNotStarted)
	}

	var specScriptRunID int64
	if specScanErr := pool.QueryRow(ctx, `
		INSERT INTO script_workflow_runs (tenant_uuid, workflow_id, run_id, script_name, script_sha256, started_at, status, indexed_by_version)
		VALUES (@tenant_uuid, 'ti-screen-test-domains-summary-spec', 'run-spec', @script_name, 'test', NOW(), 'COMPLETED', 1)
		RETURNING id
	`, pgx.NamedArgs{
		"tenant_uuid": tenant.DefaultTenantUUID,
		"script_name": pipeline.TouchlessPipelineScriptName,
	}).Scan(&specScriptRunID); specScanErr != nil {
		t.Fatalf("failed to insert spec script workflow run: %v", specScanErr)
	}
	specRun, specRunErr := pipeline.GetOrCreatePipelineRun(ctx, pool, pipeline.GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: specScriptRunID,
		Scope:               pipeline.TouchlessPipelineSpecScope(),
	})
	if specRunErr != nil {
		t.Fatalf("failed to create spec pipeline run: %v", specRunErr)
	}
	specHostname := hostnames[0]
	if _, _, applyErr := pipeline.ApplyNodeTransition(ctx, pool,
		pipeline.NodeTransitionArgs{
			PipelineRunID:    specRun.ID,
			DatacenterNodeID: "dcn-" + specHostname,
			Hostname:         &specHostname,
			TransitionType:   pipeline.NodeTransitionMovedToHealthy,
			Phase:            pipeline.PhaseNone,
			ReasonCode:       pipeline.ReasonCodeNone,
		},
		pipeline.NodeStateArgs{
			DatacenterNodeID:   "dcn-" + specHostname,
			Hostname:           &specHostname,
			CurrentPhase:       pipeline.PhaseNone,
			CurrentPhaseStatus: pipeline.PhaseStatusPassed,
			NextStep:           pipeline.PhaseNone,
		}); applyErr != nil {
		t.Fatalf("failed to apply spec pipeline transition: %v", applyErr)
	}

	specData, specDataErr := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{
		Page: 1, PageSize: 50, Filters: map[string]string{screenTestPipelineQueryParam: string(pipeline.PipelineTouchlessSpecTesting)},
	})
	if specDataErr != nil {
		t.Fatalf("getDomainsSummaryData spec view failed: %v", specDataErr)
	}
	specRows := rowByDomain(t, specData)
	if got := specRows["dom1"]["prod_ready"]; got != string(pipeline.ProdReadinessReady) {
		t.Errorf("spec dom1 prod_ready = %v, want %v", got, pipeline.ProdReadinessReady)
	}
	if got := specRows["dom1"]["healthy"]; got != (domainClearedNodesCell{Cleared: 1, Total: 2, Hostlist: specHostname}) {
		t.Errorf("spec dom1 healthy = %v, want one spec-cleared node", got)
	}
	if _, exists := specRows["dom1"]["notifications"]; !exists {
		t.Error("spec dom1 does not expose its indicators")
	}

	t.Run("cleared nodes sort uses the count", func(t *testing.T) {
		sorted, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{
			Page: 1, PageSize: 50, SortColumn: "healthy", SortDir: htmlutil.SortDesc, Filters: map[string]string{},
		})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		if len(sorted.Rows) != 2 {
			t.Fatalf("sorted rows = %d, want 2", len(sorted.Rows))
		}
		if got := sorted.Rows[0].(map[string]any)["domain"]; got != "dom1" {
			t.Errorf("first domain = %v, want dom1", got)
		}
	})

	t.Run("in cluster filter selects domains by topology membership", func(t *testing.T) {
		data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{
			Page: 1, PageSize: 50, Filters: map[string]string{"in_cluster": "yes"},
		})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		if len(data.Rows) != 2 || data.TotalItems != 2 {
			t.Errorf("in_cluster=yes rows = %d (total %d), want 2", len(data.Rows), data.TotalItems)
		}
		// Both fixture domains are in topology, so nothing is departed.
		data, err = module.getDomainsSummaryData(ctx, htmlutil.TableRequest{
			Page: 1, PageSize: 50, Filters: map[string]string{"in_cluster": "no"},
		})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		if len(data.Rows) != 0 || data.TotalItems != 0 {
			t.Errorf("in_cluster=no rows = %d (total %d), want 0", len(data.Rows), data.TotalItems)
		}
	})

	t.Run("no hostname resolves in the registry", func(t *testing.T) {
		module.nodeRegistryProvider = newMockNodeRegistryProvider()
		defer func() { module.nodeRegistryProvider = registry }()

		data, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}})
		if err != nil {
			t.Fatalf("getDomainsSummaryData failed: %v", err)
		}
		for domain, row := range rowByDomain(t, data) {
			if got := row["healthy"]; got != "-" {
				t.Errorf("%s: healthy = %v, want -", domain, got)
			}
			if _, exists := row["healthy_nodes"]; exists {
				t.Errorf("%s: obsolete healthy_nodes field is still present", domain)
			}
		}
	})

	t.Run("registry lookup failure fails the table", func(t *testing.T) {
		module.nodeRegistryProvider = &mockNodeRegistryProvider{listErr: fmt.Errorf("registry down")}
		defer func() { module.nodeRegistryProvider = registry }()

		if _, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}}); err == nil {
			t.Fatal("expected getDomainsSummaryData to propagate the registry error, got nil")
		}
	})

	t.Run("missing node registry fails the table", func(t *testing.T) {
		module.nodeRegistryProvider = nil
		defer func() { module.nodeRegistryProvider = registry }()

		if _, err := module.getDomainsSummaryData(ctx, htmlutil.TableRequest{Page: 1, PageSize: 50, Filters: map[string]string{}}); err == nil {
			t.Fatal("expected getDomainsSummaryData to fail without a node registry, got nil")
		}
	})
}

func TestRollUpDomainProdReadiness(t *testing.T) {
	hostnames := []string{"h1", "h2", "h3"}
	tests := []struct {
		name      string
		readiness map[string]pipeline.ProdReadiness
		want      string
	}{
		{"no pipeline state at all", nil, prodReadyNotStarted},
		{
			"every node graduated",
			map[string]pipeline.ProdReadiness{"h1": pipeline.ProdReadinessReady, "h2": pipeline.ProdReadinessReady, "h3": pipeline.ProdReadinessReady},
			string(pipeline.ProdReadinessReady),
		},
		{
			"one node still testing holds the domain",
			map[string]pipeline.ProdReadiness{"h1": pipeline.ProdReadinessReady, "h2": pipeline.ProdReadinessTesting, "h3": pipeline.ProdReadinessReady},
			string(pipeline.ProdReadinessTesting),
		},
		{
			"one stopped node outranks testing",
			map[string]pipeline.ProdReadiness{"h1": pipeline.ProdReadinessTesting, "h2": pipeline.ProdReadinessNotReady, "h3": pipeline.ProdReadinessReady},
			string(pipeline.ProdReadinessNotReady),
		},
		{
			// Coverage grows rack by rack, so unseen nodes must not drag a
			// half-onboarded domain down to not-started.
			"partially onboarded domain reports on what it knows",
			map[string]pipeline.ProdReadiness{"h2": pipeline.ProdReadinessReady},
			string(pipeline.ProdReadinessReady),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := rollUpDomainProdReadiness(hostnames, tt.readiness); got != tt.want {
				t.Errorf("rollUpDomainProdReadiness() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestTopologySummaryRollupCellsFoldFastPhases(t *testing.T) {
	t.Parallel()

	cols := func(phases ...pipeline.PhaseType) []domainSummaryPhaseColumn {
		out := make([]domainSummaryPhaseColumn, len(phases))
		for i, p := range phases {
			out[i] = domainSummaryPhaseColumn{Phase: p}
		}
		return out
	}
	// Buckets each status the way loadTopologySummaryRollup does.
	rollupOf := func(kinds ...string) *topologySummaryRollup {
		r := &topologySummaryRollup{latestByHostPhase: map[topologySummaryHostPhase]*history.ScreenTestHistory{}}
		for _, kind := range kinds {
			phase := phaseForEvent(ScreenTestEntrypointPrefix+kind, "")
			r.latestByHostPhase[topologySummaryHostPhase{hostname: "n1", phase: phase}] = &history.ScreenTestHistory{EventType: history.EventTypePassed}
		}
		return r
	}
	const fastIn, fastCross = "screen_fast_in_domain_phase", "screen_fast_cross_domain_phase"

	tests := []struct {
		name    string
		columns []domainSummaryPhaseColumn
		kinds   []string
		want    map[pipeline.PhaseType]string
	}{
		{
			name:    "touchless columns show fast results under MNST and MRST",
			columns: cols(pipeline.PhaseSNST, pipeline.PhaseMNST, pipeline.PhaseMRST, pipeline.PhaseWLST),
			kinds:   []string{fastIn, fastCross},
			want: map[pipeline.PhaseType]string{
				pipeline.PhaseSNST: phaseCellNone, pipeline.PhaseMNST: phaseCellPass,
				pipeline.PhaseMRST: phaseCellPass, pipeline.PhaseWLST: phaseCellNone,
			},
		},
		{
			name:    "fast columns keep their own results",
			columns: cols(pipeline.PhaseSNST, pipeline.PhaseFastInDomain, pipeline.PhaseFastCrossDomain, pipeline.PhaseWLST),
			kinds:   []string{fastIn, fastCross},
			want: map[pipeline.PhaseType]string{
				pipeline.PhaseSNST: phaseCellNone, pipeline.PhaseFastInDomain: phaseCellPass,
				pipeline.PhaseFastCrossDomain: phaseCellPass, pipeline.PhaseWLST: phaseCellNone,
			},
		},
		{
			name:    "a view with both columns never double counts",
			columns: cols(pipeline.PhaseMRST, pipeline.PhaseFastCrossDomain),
			kinds:   []string{fastCross},
			want: map[pipeline.PhaseType]string{
				pipeline.PhaseMRST: phaseCellNone, pipeline.PhaseFastCrossDomain: phaseCellPass,
			},
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := rollupOf(tt.kinds...).cells([]string{"n1"}, tt.columns)
			for phase, want := range tt.want {
				if status := got.Phases[phase].Status; status != want {
					t.Errorf("phase %s = %q, want %q", phase, status, want)
				}
			}
		})
	}
}
