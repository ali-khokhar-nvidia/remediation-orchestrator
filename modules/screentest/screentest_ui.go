// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"archive/zip"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"html/template"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results/parser"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/fileutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/httpresponse"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

//go:embed templates/*
var templateFS embed.FS

// ExternalLinks holds base URLs for external tool links rendered by temporal-button components
type ExternalLinks struct {
	TemporalUIBasePath string
	GrafanaBasePath    string
}

func (m *Module) externalLinks() ExternalLinks {
	return ExternalLinks{
		TemporalUIBasePath: m.temporalUIBaseURL,
		GrafanaBasePath:    m.workflowLogsBaseURL,
	}
}

// ResultGroup represents a converged group of nodes with SLURM node list syntax
type ResultGroup struct {
	Nodes    []string `json:"nodes"`
	NodeList string   `json:"node_list"`
}

// EntrypointInfo contains entrypoint metadata for rendering the form
type EntrypointInfo struct {
	Name       string
	ScriptName string
	Script     string // Combined script:entrypoint format
	ScriptID   *uuid.UUID

	PresetConfig     *PresetConfig
	LaunchArgsConfig *LaunchArgsConfig
}

// EntrypointInfoArgs contains the arguments to get a registered entrypoint
type EntrypointInfoArgs struct {
	scriptID       *uuid.UUID
	scriptName     string
	entrypointName string
}

// FormPageData contains all data needed to render the screen test form
type FormPageData struct {
	Title                 string
	ModuleConfig          *ModuleConfig
	AvailableEntrypoints  []EntrypointInfo
	DefaultMaxParallel    int
	MaxParallelTestsCap   int
	DefaultRetries        int
	Links                 ExternalLinks
	CloneConfig           *ScreenTestOptions
	AvailableReservations []string
	MaxTagsPerRun         int
	AvailableCategories   []string
	// SlurmAvailable gates the SLURM node-selection UI; false when the
	// optional SlurmProvider is not wired.
	SlurmAvailable bool
}

const (
	maxSummariesPerPage = 200
	// maxSummariesPages caps the pagination loop in getSummaries as a safety guard
	// against infinite loops; real termination is driven by totalCount from the store.
	maxSummariesPages = 10000
)

// getSummaries pages through GetSummariesForWorkflow until all summaries are retrieved.
// The loop is bounded by totalCount from the first page and capped at maxSummariesPages to
// guard against runaway iteration if the store returns inconsistent pagination data.
// Returns (summaries, totalCount, error). On a mid-pagination error, partial results and
// the totalCount from page 1 are returned alongside the error so callers can detect truncation.
func (m *Module) getSummaries(ctx context.Context, orchestrationWorkflowID string) (summaries []*results.ScreentestRunSummary, totalCount int, err error) {
	var page int
	for page = 1; page <= maxSummariesPages; page++ {
		var batch []*results.ScreentestRunSummary
		var tc int
		batch, tc, err = m.resultsStore.GetSummariesForWorkflow(ctx, orchestrationWorkflowID, page, maxSummariesPerPage)
		if err != nil {
			return
		}
		if page == 1 {
			// Capture the total row count once from the first page. Subsequent pages
			// return the same value unless a concurrent insert occurred between fetches,
			// in which case a stable reference avoids an inconsistent exit condition.
			totalCount = tc
		}
		summaries = append(summaries, batch...)
		if len(batch) < maxSummariesPerPage || len(summaries) >= totalCount {
			break
		}
	}
	if page > maxSummariesPages {
		m.logger.Warn("getSummaries hit page cap; report data is incomplete",
			"workflow_id", orchestrationWorkflowID,
			"fetched", len(summaries),
			"total_count", totalCount,
			"page_cap", maxSummariesPages,
		)
		m.metrics.recordSummariesTruncated()
	}
	return
}

// workflowSummary holds the common fetch results used by both the status and report handlers.
// Each handler then does its own enrichment on top of this shared base.
type workflowSummary struct {
	Summaries   []*results.ScreentestRunSummary
	TotalCount  int
	SummaryIDs  []int64
	RunIDs      []string
	NodesMap    map[int64][]*results.NodeWithStatus
	GroupCtxMap map[string]*results.GroupContext
}

// getWorkflowSummary fetches all summaries plus their supporting context
// (nodes, group context) for a workflow. Node and group context errors are logged
// and result in empty maps — callers receive partial data rather than a hard failure.
// A non-nil error means getSummaries failed; the returned struct may still contain
// partial data and callers should use it accordingly.
func (m *Module) getWorkflowSummary(ctx context.Context, orchestrationWorkflowID string) (*workflowSummary, error) {
	d := &workflowSummary{
		NodesMap:    map[int64][]*results.NodeWithStatus{},
		GroupCtxMap: map[string]*results.GroupContext{},
	}

	summaries, tc, err := m.getSummaries(ctx, orchestrationWorkflowID)
	d.Summaries = summaries
	d.TotalCount = tc

	if len(summaries) == 0 {
		return d, err
	}

	d.SummaryIDs = make([]int64, len(summaries))
	d.RunIDs = make([]string, len(summaries))
	for i, s := range summaries {
		d.SummaryIDs[i] = s.ID
		d.RunIDs[i] = s.RunID
	}

	if nodesMap, nErr := m.resultsStore.GetNodesForSummaries(ctx, d.SummaryIDs); nErr != nil {
		m.logger.Error("Failed to get nodes for summaries", "error", nErr, "workflow_id", orchestrationWorkflowID)
	} else {
		d.NodesMap = nodesMap
	}

	if groupCtxMap, gcErr := m.resultsStore.GetSummaryGroupContext(ctx, d.RunIDs); gcErr != nil {
		m.logger.Error("Failed to get group context for summaries", "error", gcErr, "workflow_id", orchestrationWorkflowID)
	} else {
		d.GroupCtxMap = groupCtxMap
	}

	return d, err
}

// SummaryWithFailures pairs a test result summary with its failed test names.
// Used by status and report templates to display per-summary result cards.
type SummaryWithFailures struct {
	Summary     *results.ScreentestRunSummary
	FailedTests []string
}

// ReportBlock holds all display data for a single test summary in the report page.
// Each block contains the summary, its per-test results, failure details, and category breakdown.
type ReportBlock struct {
	Summary            *results.ScreentestRunSummary
	FailedTests        []string
	TestResultsList    []*results.ScreentestRunResult
	AllFailures        []*results.ScreentestTestFailure
	FailureCategories  map[string]int
	ArtifactGroups     []ArtifactGroup
	TotalArtifactCount int
	ExtensionsJSON     string
}

// TestTypeAggregate groups all summaries of the same test type for
// one aggregated card on the status page instead of N per-group cards.
type TestTypeAggregate struct {
	TestType        string
	OverallPassed   bool
	TotalGroups     int
	PassedGroups    int
	FailedGroups    int
	TotalTests      int
	PassedTests     int
	FailedTests     int
	SkippedTests    int
	FailedTestNames []string
	NodeCount       int
	FailedNodeCount int
	NodeListSyntax  string
	FailedNodeList  string
	TestTimestamp   time.Time
	SchemaVersion   string
}

// ReportBlockEnriched extends ReportBlock with per-node data and group context.
type ReportBlockEnriched struct {
	ReportBlock
	Nodes                []results.NodeWithStatus
	FailedNodes          []string
	GroupCtx             *results.GroupContext
	TestDetailsTableHTML template.HTML
	// PRISM enrichment for the MNST/MRST/WLST accordion; empty on SNST, which
	// carries the same information in its matrix subrow and section card. Keyed
	// by failure ID rather than positionally so the template cannot silently
	// pair a row with the wrong failure.
	FailureAnalysis map[int64]failureAnalysisView
	// The run recommendation for this block's summary. Both are set together or
	// neither is, so the reasoning can never appear without the chip it explains.
	RunRecChip      template.HTML
	RunRecReasoning template.HTML
	// Failure whose accordion row opens by default.
	ExpandedFailureID int64
}

// NodeLabel lists the block's hosts as a Slurm node list so the label stays
// compact, with a space after each comma between list elements so a long label
// can wrap.
func (b ReportBlockEnriched) NodeLabel() string {
	names := make([]string, 0, len(b.Nodes))
	for _, n := range b.Nodes {
		names = append(names, n.Hostname)
	}
	return strings.Join(slurmutil.NodeListElements(names), ", ")
}

// ReportTypeSection groups all report blocks of the same test type.
// Contains either a NodeTestMatrix (for SNST) or per-group blocks (for MNST/MRST/WLST).
type ReportTypeSection struct {
	TestType  string
	Aggregate TestTypeAggregate
	Blocks    []ReportBlockEnriched
	Matrix    *NodeTestMatrix // populated for SNST (single-node types)
	RunRec    template.HTML   // run-recommendation card, populated for SNST; empty when no analysis rows exist
}

// NodeTestMatrix is a compact node x test grid for single-node test types (SNST).
// Each row is a node, each column is a test, cells show pass/fail.
type NodeTestMatrix struct {
	Nodes      []string                         // sorted hostnames
	Tests      []string                         // sorted unique test names
	Cells      map[string]map[string]CellData   // [hostname][testname] collapsed worst-status cell, for filter/sort/pass-fail
	Runs       map[string]map[string][]CellData // [hostname][testname] every run, in execution order, for display
	NodePassed map[string]bool                  // per-node overall status (for filtering)
}

// TotalRuns counts every individual test run across the matrix, respecting the
// current Nodes/Tests selection (so a filtered matrix reports its filtered total).
// This is the number that reconciles with the status view's total test count.
func (m *NodeTestMatrix) TotalRuns() int {
	n := 0
	for _, node := range m.Nodes {
		row := m.Runs[node]
		for _, t := range m.Tests {
			n += len(row[t])
		}
	}
	return n
}

// GroupSize reports how many runs a test column expands to per node — its group
// size, shown next to the column header (e.g. "nvssvt ×9"). The max across nodes
// is used so an extra retry on one node still surfaces in the header.
func (m *NodeTestMatrix) GroupSize(testName string) int {
	maxRuns := 0
	for _, node := range m.Nodes {
		if n := len(m.Runs[node][testName]); n > maxRuns {
			maxRuns = n
		}
	}
	return maxRuns
}

// AllPassed reports whether every node in the matrix passed all its tests.
func (m *NodeTestMatrix) AllPassed() bool {
	if len(m.NodePassed) == 0 {
		return false
	}
	for _, passed := range m.NodePassed {
		if !passed {
			return false
		}
	}
	return true
}

// CellData holds the status of a single test on a single node.
type CellData struct {
	Status        string
	HostStatus    string
	FailureReason string
	ArtifactPath  string
	ResultID      int64
}

// buildNodeTestMatrix builds a compact node x test grid from SNST test results.
func buildNodeTestMatrix(data []*results.TestResultWithNode) *NodeTestMatrix {
	nodeSet := make(map[string]bool)
	testSet := make(map[string]bool)
	cells := make(map[string]map[string]CellData)
	runs := make(map[string]map[string][]CellData)

	for _, r := range data {
		nodeSet[r.Hostname] = true
		testSet[r.TestName] = true
		if cells[r.Hostname] == nil {
			cells[r.Hostname] = make(map[string]CellData)
			runs[r.Hostname] = make(map[string][]CellData)
		}
		newCell := CellData{
			Status:        r.Status,
			HostStatus:    r.HostStatus,
			FailureReason: r.FailureReason,
			ArtifactPath:  r.ArtifactPath,
			ResultID:      r.ResultID,
		}
		// Keep every run so the report can show tests that ran more than once
		// (e.g. healthcheck at start and end, or nvssvt's subtests) instead of
		// collapsing them away.
		runs[r.Hostname][r.TestName] = append(runs[r.Hostname][r.TestName], newCell)

		existing, hasExisting := cells[r.Hostname][r.TestName]
		// The collapsed cell drives filtering, sorting and per-node pass/fail.
		// When the same test name appears multiple times, keep the worst status —
		// a failure should not be overwritten by a subsequent pass.
		if hasExisting && (existing.Status == results.StatusFailed || existing.Status == results.StatusErrored) && (newCell.Status == results.StatusPassed || newCell.Status == results.StatusSkipped) {
			continue
		}
		cells[r.Hostname][r.TestName] = newCell
	}

	nodes := make([]string, 0, len(nodeSet))
	for n := range nodeSet {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)

	tests := make([]string, 0, len(testSet))
	for t := range testSet {
		tests = append(tests, t)
	}
	sort.Strings(tests)

	nodePassed := make(map[string]bool, len(nodes))
	for node, row := range cells {
		passed := true
		for _, cell := range row {
			if cell.Status != results.StatusPassed {
				passed = false
			}
		}
		nodePassed[node] = passed
	}

	return &NodeTestMatrix{
		Nodes:      nodes,
		Tests:      tests,
		Cells:      cells,
		Runs:       runs,
		NodePassed: nodePassed,
	}
}

// filterNodeTestMatrix returns a new NodeTestMatrix containing only test columns
// whose name contains substr (case-insensitive). NodePassed is recomputed from
// the filtered columns. Returns m unchanged if all tests match.
func filterNodeTestMatrix(m *NodeTestMatrix, substr string) *NodeTestMatrix {
	lower := strings.ToLower(substr)
	var filtered []string
	for _, t := range m.Tests {
		if strings.Contains(strings.ToLower(t), lower) {
			filtered = append(filtered, t)
		}
	}
	if len(filtered) == len(m.Tests) {
		return m
	}
	if len(filtered) == 0 {
		return &NodeTestMatrix{
			Nodes:      m.Nodes,
			Tests:      nil,
			Cells:      m.Cells,
			Runs:       m.Runs,
			NodePassed: make(map[string]bool, len(m.Nodes)),
		}
	}
	nodePassed := make(map[string]bool, len(m.Nodes))
	for _, node := range m.Nodes {
		passed := true
		for _, t := range filtered {
			c, ok := m.Cells[node][t]
			if !ok || c.Status != results.StatusPassed {
				passed = false
				break
			}
		}
		nodePassed[node] = passed
	}
	return &NodeTestMatrix{
		Nodes:      m.Nodes,
		Tests:      filtered,
		Cells:      m.Cells, // reuse; template only ranges over filtered Tests
		Runs:       m.Runs,  // reuse; template only ranges over filtered Tests
		NodePassed: nodePassed,
	}
}

// recomputeAggregate rebuilds the test-count and group-level pass/fail fields of
// orig from the already-filtered blocks. Node-level fields (NodeCount,
// FailedNodeCount, NodeListSyntax, FailedNodeList, TestTimestamp, SchemaVersion)
// are preserved from orig because testName filtering does not change which nodes
// or summaries are included.
func recomputeAggregate(orig TestTypeAggregate, blocks []ReportBlockEnriched) TestTypeAggregate {
	agg := orig // copy — reuse node/timestamp/schema fields
	agg.TotalTests = 0
	agg.PassedTests = 0
	agg.FailedTests = 0
	agg.SkippedTests = 0
	agg.TotalGroups = len(blocks)
	agg.PassedGroups = 0
	agg.FailedGroups = 0
	agg.FailedTestNames = nil
	seen := make(map[string]bool)
	for _, b := range blocks {
		for _, r := range b.TestResultsList {
			agg.TotalTests++
			switch r.Status {
			case results.StatusPassed:
				agg.PassedTests++
			case results.StatusSkipped:
				agg.SkippedTests++
			default:
				agg.FailedTests++
			}
		}
		if len(b.FailedTests) == 0 {
			agg.PassedGroups++
		} else {
			agg.FailedGroups++
			for _, name := range b.FailedTests {
				if !seen[name] {
					seen[name] = true
					agg.FailedTestNames = append(agg.FailedTestNames, name)
				}
			}
		}
	}
	agg.OverallPassed = len(blocks) > 0 && agg.FailedGroups == 0
	return agg
}

// aggregateByTestType groups summaries by TestType and computes aggregate stats.
func aggregateByTestType(summaries []SummaryWithFailures, nodesPerSummary map[int64][]*results.NodeWithStatus) []TestTypeAggregate {
	byType := make(map[string][]SummaryWithFailures)
	var order []string
	for _, s := range summaries {
		tt := s.Summary.TestType
		if _, exists := byType[tt]; !exists {
			order = append(order, tt)
		}
		byType[tt] = append(byType[tt], s)
	}

	var aggregates []TestTypeAggregate
	for _, tt := range order {
		group := byType[tt]
		agg := TestTypeAggregate{
			TestType:    tt,
			TotalGroups: len(group),
		}

		allPassed := true
		failedNames := make(map[string]bool)
		allNodes := make(map[string]bool)
		failedNodeSet := make(map[string]bool)

		for _, s := range group {
			agg.TotalTests += s.Summary.TotalTests
			agg.PassedTests += s.Summary.PassedTests
			agg.FailedTests += s.Summary.FailedTests
			agg.SkippedTests += s.Summary.SkippedTests

			if s.Summary.OverallPassed {
				agg.PassedGroups++
			} else {
				agg.FailedGroups++
				allPassed = false
			}

			for _, name := range s.FailedTests {
				failedNames[name] = true
			}

			if agg.TestTimestamp.IsZero() || s.Summary.TestTimestamp.Before(agg.TestTimestamp) {
				agg.TestTimestamp = s.Summary.TestTimestamp
			}
			if agg.SchemaVersion == "" {
				agg.SchemaVersion = s.Summary.SchemaVersion
			}

			for _, node := range nodesPerSummary[s.Summary.ID] {
				allNodes[node.Hostname] = true
				if node.HostStatus != "" && node.HostStatus != results.StatusPassed && node.HostStatus != results.StatusSkipped {
					failedNodeSet[node.Hostname] = true
				}
			}
		}

		agg.OverallPassed = allPassed
		agg.NodeCount = len(allNodes)
		agg.FailedNodeCount = len(failedNodeSet)

		for name := range failedNames {
			agg.FailedTestNames = append(agg.FailedTestNames, name)
		}
		sort.Strings(agg.FailedTestNames)

		nodeList := make([]string, 0, len(allNodes))
		for n := range allNodes {
			nodeList = append(nodeList, n)
		}
		sort.Strings(nodeList)
		agg.NodeListSyntax = slurmutil.ConvertToNodeListSyntax(nodeList)

		failedNodeList := make([]string, 0, len(failedNodeSet))
		for n := range failedNodeSet {
			failedNodeList = append(failedNodeList, n)
		}
		sort.Strings(failedNodeList)
		agg.FailedNodeList = slurmutil.ConvertToNodeListSyntax(failedNodeList)

		aggregates = append(aggregates, agg)
	}

	// Sort: failed types first, then alphabetical
	sort.SliceStable(aggregates, func(i, j int) bool {
		if aggregates[i].OverallPassed != aggregates[j].OverallPassed {
			return !aggregates[i].OverallPassed
		}
		return aggregates[i].TestType < aggregates[j].TestType
	})

	return aggregates
}

// PageTitle implements htmlutil.PageData.
func (f FormPageData) PageTitle() string { return f.Title }

// RegisterAuthorizedRoutes registers HTTP routes for the screentest module.
func (m *Module) RegisterAuthorizedRoutes(r *authz.AuthorizedMux) {
	// Main page shows list of Screen Test workflows
	r.HandleFunc("GET /screen-test", ScopeScreentestView, m.handleScreenTestList)
	// Form for creating new Screen Test workflow
	r.HandleFunc("GET /screen-test/new", ScopeScreentestManage, m.handleScreenTestForm)
	// Clone an existing Screen Test workflow
	r.HandleFunc("GET /screen-test/new/clone/{workflowID}", ScopeScreentestManage, m.handleCloneScreenTest)
	// Start a new ScreenTest workflow
	r.HandleFunc("POST /screen-test/start", ScopeScreentestManage, m.handleScreenTestStart)
	// Cancel a ScreenTest workflow
	r.HandleFunc("POST /screen-test/cancel/{workflowID}/{runID}", ScopeScreentestManage, m.handleCancelScreenTest)
	// Preview nodes based on selection criteria
	r.HandleFunc("POST /screen-test/preview-nodes", ScopeScreentestView, m.handlePreviewNodes)
	// Check for node conflicts with running screen tests
	r.HandleFunc("POST /screen-test/check-node-conflicts", ScopeScreentestView, m.handleCheckNodeConflicts)
	// View status of a specific workflow (tracker-based)
	r.HandleFunc("GET /screen-test/status/{workflowID}", ScopeScreentestView, m.handleScreenTestStatus)
	// View detail of a specific phase within a workflow
	r.HandleFunc("GET /screen-test/status/{workflowID}/phase/{phaseNum}", ScopeScreentestView, m.handleScreenTestPhaseDetail)
	// Get a list of tags for auto-completion
	r.HandleFunc("GET /screen-test/tags", ScopeScreentestView, m.handleScreenTestTags)
	// Update tags for a ScreenTest workflow
	r.HandleFunc("PUT /screen-test/run/{runID}/tags", ScopeScreentestManage, m.handleUpdateScreenTestTags)
	// Toggle subscription (favorite) for a ScreenTest run
	r.HandleFunc("POST /screen-test/subscription/{runID}/toggle", ScopeScreentestManage, m.handleToggleSubscription)
	// See the cluster overview page
	r.HandleFunc("GET /screen-test/cluster-status", ScopeScreentestView, m.handleClusterOverview)
	r.HandleFunc("GET /screen-test/cluster-overview", ScopeScreentestView, http.RedirectHandler("/screen-test/cluster-status", http.StatusMovedPermanently).ServeHTTP)
	// topology table
	r.HandleFunc("GET /screen-test/cluster-topology", ScopeScreentestView, m.handleTopologyTable)
	r.HandleFunc("GET /screen-test/domains-summary", ScopeScreentestView, m.handleDomainsSummary)
	r.HandleFunc("GET /screen-test/domains-burnup", ScopeScreentestView, m.handleDomainsBurnup)
	r.HandleFunc("GET /screen-test/nodes-burnup", ScopeScreentestView, m.handleNodesBurnup)
	r.HandleFunc("GET /screen-test/domain/{domain}", ScopeScreentestView, m.handleDomainDetail)
	r.HandleFunc("GET /screen-test/domain/{domain}/rack/{rack}", ScopeScreentestView, m.handleRackDetail)
	r.HandleFunc("GET /screen-test/domain/{domain}/notifications", ScopeScreentestView, m.handleDomainNotificationsFragment)
	r.HandleFunc("GET /screen-test/domain/{domain}/rack/{rack}/notifications", ScopeScreentestView, m.handleRackNotificationsFragment)
	r.HandleFunc("GET /screen-test/topology-table", ScopeScreentestView, http.RedirectHandler("/screen-test/cluster-topology", http.StatusMovedPermanently).ServeHTTP)
	r.HandleFunc("GET "+sniffCoverageBasePath, ScopeScreentestView, m.handleSniffCoverage)
	// Touchless pipeline graph view
	r.HandleFunc("GET /screen-test/pipeline/touchless", ScopeScreentestView, m.handleTouchlessPipelineGraph)
	r.HandleFunc("GET /screen-test/pipeline/touchless/log", ScopeScreentestView, m.handleTouchlessPipelineLog)
	r.HandleFunc("GET /screen-test/pipeline/touchless/state-summary", ScopeScreentestView, m.handleTouchlessPipelineStateSummary)
	r.HandleFunc("GET /screen-test/pipeline/touchless/overview", ScopeScreentestView, m.handleTouchlessPipelineOverview)
	// View detailed test results report (opens in new tab)
	r.HandleFunc("GET /screen-test/report/{workflowID}", ScopeScreentestView, m.handleScreenTestReport)
	r.HandleFunc("GET /screen-test/report-v2/{workflowID}", ScopeScreentestView, m.handleScreenTestReportV2)
	// HTMX endpoint for test details table sorting/filtering/pagination within report
	r.HandleFunc("GET /screen-test/report/test-details/{summaryID}", ScopeScreentestView, m.handleReportTestDetailsTable)
	// HTMX endpoint for SNST node health matrix table sorting/filtering/pagination
	r.HandleFunc("GET /screen-test/report/snst-matrix/{workflowID}", ScopeScreentestView, m.handleReportSNSTMatrixTable)
	// Test results table with filters
	r.HandleFunc("GET /screen-test/test-results", ScopeScreentestView, m.handleTestResults)

	// PRISM trace run list
	r.HandleFunc("GET "+prismRunsBasePath, ScopeScreentestView, m.handlePrismRuns)
	r.HandleFunc("GET "+prismRunsBasePath+"/{summaryID}", ScopeScreentestView, m.handlePrismRunDetail)
	// 301 redirect from old path, preserving query parameters.
	// http.RedirectHandler is NOT used because it drops query params.
	r.HandleFunc("GET /screen-test/failures", ScopeScreentestView, func(w http.ResponseWriter, r *http.Request) {
		target := "/screen-test/test-results"
		if r.URL.RawQuery != "" {
			target += "?" + r.URL.RawQuery
		}
		http.Redirect(w, r, target, http.StatusMovedPermanently)
	})
	// Node health history feed (cursor-based pagination)
	r.HandleFunc("GET /api/v1/screen-test/node-health-history", ScopeScreentestView, m.apiNodeHealthHistory)
	// Result reads for programmatic gap analysis. These cover the same rows as
	// the /screen-test/test-results page, but as a declared JSON contract rather
	// than whatever that table happens to render.
	r.HandleFunc("GET /api/v1/screen-test/test-results", ScopeScreentestView, m.apiTestResults)
	r.HandleFunc("GET /api/v1/screen-test/runs", ScopeScreentestView, m.apiRuns)
	r.HandleFunc("GET /api/v1/screen-test/runs/{workflowID}/report-overview", ScopeScreentestView, httpresponse.Handler(m.logger, m.apiReportOverview))
	r.HandleFunc("GET /api/v1/screen-test/summaries/{summaryID}/report-data", ScopeScreentestView, httpresponse.Handler(m.logger, m.apiReportAnalysis))
	r.HandleFunc("GET /api/v1/screen-test/runs/{workflowID}/summaries", ScopeScreentestView, m.apiRunSummaries)
	r.HandleFunc("GET /api/v1/screen-test/runs/{workflowID}/failures", ScopeScreentestView, m.apiRunFailures)
	r.HandleFunc("GET /api/v1/screen-test/node-group-runs/{runID}", ScopeScreentestView, m.apiNodeGroupRun)
	r.HandleFunc("GET /api/v1/screen-test/runs/{workflowID}/node-groups", ScopeScreentestView, m.apiRunNodeGroups)
	r.HandleFunc("GET /api/v1/screen-test/runs/{workflowID}/artifacts", ScopeScreentestView, httpresponse.Handler(m.logger, m.apiRunArtifacts))
	r.HandleFunc("GET /api/v1/screen-test/run-artifacts/{artifactID}/download-url", ScopeScreentestView, httpresponse.Handler(m.logger, m.apiRunArtifactDownloadURL))
	// Override API: mark test results as transient failure / false positive
	r.HandleFunc("POST /api/v1/screen-test/overrides", ScopeScreentestManage, m.handleCreateOverrides)
	r.HandleFunc("GET /api/v1/screen-test/overrides", ScopeScreentestView, m.handleGetOverrides)
	r.HandleFunc("POST /api/v1/screen-test/classification-corrections", ScopeScreentestManage, m.handleCreateClassificationCorrections)
	r.HandleFunc("GET /api/v1/screen-test/domain-notes", ScopeScreentestView, m.handleGetDomainNote)
	r.HandleFunc("POST /api/v1/screen-test/domain-notes", ScopeScreentestManage, m.handleUpsertDomainNote)
	r.HandleFunc("POST /api/v1/screen-test/domain-threshold-overrides", ScopeScreentestManage, m.handleCreateDomainThresholdOverride)
	r.HandleFunc("POST /api/v1/screen-test/domain-threshold-overrides/{overrideID}/revoke", ScopeScreentestManage, m.handleRevokeDomainThresholdOverride)
	r.HandleFunc("POST /api/v1/screen-test/pipeline-notifications/dismiss", ScopeScreentestManage, m.handleDismissPipelineNotification)
	r.HandleFunc("POST /api/v1/screen-test/pipeline-notifications/reopen", ScopeScreentestManage, m.handleReopenPipelineNotification)
	// View the current status and test history of a specific node
	r.HandleFunc("GET /screen-test/node/{clusterID}/{hostname}", ScopeScreentestView, m.handleScreenTestNode) // Deprecated (redirects to /screen-test/node/{hostname})
	r.HandleFunc("GET /screen-test/node/{hostname}", ScopeScreentestView, m.handleScreenTestNode)
	// Get a list of entrypoints by ID
	r.HandleFunc("GET /screen-test/scripts/{scriptID}/entrypoints", ScopeScreentestView, m.handleGetEntrypointsByScriptID)
	// Keep result JSON on the application origin so report previews can read it.
	r.HandleFunc("GET /screen-test/results/{summaryID}/json", ScopeScreentestView, m.handleResultJSON)
	r.HandleFunc("GET /screen-test/results/{resultID}/artifacts", ScopeScreentestView, m.handleArtifactDownload)
	r.HandleFunc("GET /screen-test/results/{resultID}/artifacts/view", ScopeScreentestView, m.handleArtifactView)
	r.HandleFunc("POST /screen-test/results/{summaryID}/run-artifacts/archive", ScopeScreentestManage, m.handlePrepareArtifactsArchive)
	r.HandleFunc("GET /screen-test/results/{summaryID}/run-artifacts/archive/{archiveID}", ScopeScreentestView, m.handleDownloadArtifactsArchive)
	m.startArchiveCleanup(context.Background())
	r.HandleFunc("GET /screen-test/run-artifacts/{artifactID}/download", ScopeScreentestView, m.handleRunArtifactDownload)
	r.HandleFunc("GET /screen-test/run-artifacts/{artifactID}/view", ScopeScreentestView, m.handleRunArtifactView)
	// Get single node tests for reporting
	r.HandleFunc("GET /screen-test/report/{workflowID}/{hostname}", ScopeScreentestView, m.handleSingleNodeTestReport)
	// Metric explorer page and data API
	r.HandleFunc("GET /screen-test/metrics/explore", ScopeScreentestView, m.handleMetricExplorer)

	r.HandleFunc("GET /screen-test/metrics/compare", ScopeScreentestView, m.handleScreenTestCompare)
	r.HandleFunc("GET /api/v1/screen-test/metrics/data", ScopeScreentestView, m.apiMetricExplorerData)
	r.HandleFunc("GET /api/v1/screen-test/metrics/catalog", ScopeScreentestView, m.apiMetricsCatalog)
	r.HandleFunc("GET /api/v1/screen-test/metrics/compare", ScopeScreentestView, m.handleMetricCompareData)
	r.HandleFunc("GET /api/v1/screen-test/metrics/available-configs", ScopeScreentestView, m.handleGetAvailableConfigs)
	// Dynamic thresholds: single lookup and outlier detection
	r.HandleFunc("GET /api/v1/screen-test/thresholds", ScopeScreentestView, m.handleGetThreshold)
	r.HandleFunc("GET /api/v1/screen-test/thresholds/outliers", ScopeScreentestView, m.handleGetOutliers)
	// Outlier dashboard
	r.HandleFunc("GET /screen-test/outliers", ScopeScreentestView, m.handleScreenTestOutliers)
	// MNST/MRST/WLST report (metrics table)
	r.HandleFunc("GET /screen-test/report/{workflowID}/{testType}/{testName}", ScopeScreentestView, m.handleTestMetricsReport)
}

// handleCancelScreenTest cancels a ScreenTest workflow
func (m *Module) handleCancelScreenTest(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	userID := router.UserFromRequest(r)

	workflowID := r.PathValue("workflowID")
	tc := temporalutil.ClientFromContext(ctx)
	info, err := core.DescribeWorkflowForTenant(ctx, tc, workflowID, r.PathValue("runID"))
	if err != nil {
		var missing *serviceerror.NotFound
		if errors.Is(err, core.ErrWorkflowNotInTenant) || errors.As(err, &missing) {
			htmlutil.WriteNotFound(w, r)
			return
		}
		m.logger.ErrorContext(ctx, "Failed to describe screen test before cancellation", "workflow_id", workflowID, "error", err)
		htmlutil.WriteInternalServerError(w, r, "Unable to retrieve workflow information.")
		return
	}
	runID := info.GetExecution().GetRunId()
	if runID == "" || info.GetType().GetName() != ScreenTestOrchestrationWorkflowName {
		htmlutil.WriteNotFound(w, r)
		return
	}

	if err := tc.CancelWorkflow(ctx, workflowID, runID); err != nil {
		http.Error(w, fmt.Sprintf("Failed to cancel workflow: %v", err), http.StatusInternalServerError)
		return
	}

	m.logger.Info(fmt.Sprintf("User %s cancelled screentest workflow %s/%s", userID, workflowID, runID))

	// wait for workflow to be cancelled, up to 10 seconds
	start := time.Now()
	for time.Since(start) < 10*time.Second {
		wfe, err := tc.DescribeWorkflowExecution(ctx, workflowID, runID)
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to describe workflow: %v", err), http.StatusInternalServerError)
			return
		}
		if wfe.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			break
		}
		time.Sleep(1 * time.Second)
	}

	// Back to the list of the tenant the run belongs to. A bare /screen-test
	// would render the default tenant's runs.
	http.Redirect(w, r, tenantScopedPath("/screen-test", tenant.IdentifierFromContext(ctx)), http.StatusSeeOther)
}

// buildAvailableEntrypoints fetches and processes entrypoints for the form for latest script versions
func (m *Module) buildAvailableEntrypoints(ctx context.Context, scriptID *uuid.UUID) ([]EntrypointInfo, error) {
	var entrypoints []*store.Entrypoint
	var err error
	if scriptID != nil {
		entrypoints, err = m.mainStore.GetEntrypointsByScriptID(ctx, *scriptID, ScreenTestEntrypoint)
	} else {
		entrypoints, err = m.mainStore.GetEntrypoints(ctx, ScreenTestEntrypoint)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to fetch ScreenTest entrypoints: %w", err)
	}

	var availableEntrypoints []EntrypointInfo
	for _, ep := range entrypoints {
		epArgs := EntrypointInfoArgs{
			scriptID:       scriptID,
			scriptName:     ep.Script.Name,
			entrypointName: ep.Name,
		}
		presetConfig, err := m.getPresetConfig(ctx, &epArgs)
		if err != nil {
			return nil, fmt.Errorf("failed to get preset config: %w", err)
		}

		launchArgsConfig, err := m.getLaunchArgsConfig(ctx, &epArgs)
		if err != nil {
			return nil, fmt.Errorf("failed to get launch args config: %w", err)
		}

		availableEntrypoints = append(availableEntrypoints, EntrypointInfo{
			Name:             ep.Name,
			ScriptName:       ep.Script.Name,
			ScriptID:         scriptID,
			Script:           fmt.Sprintf("%s:%s", ep.Script.Name, ep.Name),
			PresetConfig:     presetConfig,
			LaunchArgsConfig: launchArgsConfig,
		})
	}
	return availableEntrypoints, nil
}

// renderFormTemplate renders the screen test form template with the given data
func (m *Module) renderFormTemplate(ctx context.Context, w http.ResponseWriter, data htmlutil.PageData) {
	htmlutil.RenderTemplateWithFuncs(ctx, templateFS, "templates/screen_test_form.html", w, data, template.FuncMap{
		"json": func(a any) string {
			buf, _ := json.Marshal(a)
			return string(buf)
		},
	})
}

// activeReservationNames returns the sorted names of active slurm reservations
// for the form's SLURM reservation dropdown.
func (m *Module) activeReservationNames(ctx context.Context) ([]string, error) {
	if m.slurmProvider == nil {
		return nil, nil
	}
	reservations, err := m.slurmProvider.GetActiveReservationsCtx(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(reservations))
	for i, r := range reservations {
		names[i] = r.Name
	}
	sort.Strings(names)
	return names, nil
}

// handleScreenTestForm displays the form for starting a new ScreenTest workflow
func (m *Module) handleScreenTestForm(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	availableEntrypoints, err := m.buildAvailableEntrypoints(ctx, nil)
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to fetch available entrypoints", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to fetch available entrypoints")
		return
	}

	// sort entrypoints by script name and entrypoint name
	sort.Slice(availableEntrypoints, func(i, j int) bool {
		return availableEntrypoints[i].ScriptName < availableEntrypoints[j].ScriptName ||
			(availableEntrypoints[i].ScriptName == availableEntrypoints[j].ScriptName &&
				availableEntrypoints[i].Name < availableEntrypoints[j].Name)
	})

	availableReservations, err := m.activeReservationNames(ctx)
	if err != nil {
		m.logger.Error("Failed to get active reservations", "error", err)
		htmlutil.WriteInternalServerError(w, r, "An internal server error occurred")
		return
	}

	var availableCategories []string
	if m.categorySelectionEnabled {
		availableCategories, err = m.listAvailableCategories(ctx)
		if err != nil {
			m.logger.Error("Failed to get available categories", "error", err)
			htmlutil.WriteInternalServerError(w, r, "An internal server error occurred")
			return
		}
	}

	data := FormPageData{
		Title:                 "Start new Screen Test",
		ModuleConfig:          m.config,
		AvailableEntrypoints:  availableEntrypoints,
		DefaultMaxParallel:    m.config.MaxParallelTests,
		MaxParallelTestsCap:   m.config.MaxParallelTestsCap,
		DefaultRetries:        *m.config.RetryAttempts,
		Links:                 m.externalLinks(),
		CloneConfig:           nil,
		AvailableReservations: availableReservations,
		MaxTagsPerRun:         MaxTagsPerRun,
		AvailableCategories:   availableCategories,
		SlurmAvailable:        m.slurmProvider != nil,
	}

	m.renderFormTemplate(ctx, w, data)
}

// handleGetEntrypointsByScriptID fetches entrypoints for a script by Script ID.
func (m *Module) handleGetEntrypointsByScriptID(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	scriptIDStr := r.PathValue("scriptID")
	scriptID, err := uuid.Parse(scriptIDStr)
	if err != nil {
		http.Error(w, "Invalid script ID", http.StatusBadRequest)
		return
	}
	entrypoints, err := m.mainStore.GetEntrypointsByScriptID(ctx, scriptID, ScreenTestEntrypoint)
	if err != nil {
		m.logger.Error("Failed to get entrypoints by script ID", "script_id", scriptID, "error", err)
		http.Error(w, "Failed to load entrypoints", http.StatusInternalServerError)
		return
	}

	// sort entrypoints by entrypoint name (they share the same script)
	sort.Slice(entrypoints, func(i, j int) bool {
		return entrypoints[i].Name < entrypoints[j].Name
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(entrypoints)
}

// handleCloneScreenTest clones an existing Screen Test workflow
func (m *Module) handleCloneScreenTest(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	workflowID := r.PathValue("workflowID")
	includeNodesParam := r.URL.Query().Get("includeNodes")
	includeNodes := includeNodesParam == "true"

	info, err := core.DescribeWorkflowForTenant(ctx, temporalutil.ClientFromContext(ctx), workflowID, "")
	runID := info.GetExecution().GetRunId()
	if err != nil || runID == "" {
		m.logger.Error("Failed to describe workflow for clone", "workflow_id", workflowID, "error", err)
		htmlutil.WriteNotFound(w, r, "Unable to retrieve workflow information. The workflow may not exist or has been archived.")
		return
	}

	// Fetch workflow arguments from Temporal
	var wfArgs ScreenTestOptions
	err = m.wfOps.GetWorkflowArgs(ctx, workflowID, runID, &wfArgs)
	if err != nil {
		m.logger.Error("Failed to get workflow arguments for clone", "workflow_id", workflowID, "run_id", runID, "error", err)
		htmlutil.WriteNotFound(w, r, "Unable to retrieve workflow configuration. The workflow data may have been archived.")
		return
	}

	// Fetch available entrypoints once for validation and form rendering
	availableEntrypoints, err := m.buildAvailableEntrypoints(ctx, wfArgs.ScriptID)
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to fetch available entrypoints", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to fetch available entrypoints")
		return
	}

	entrypointExists := slices.ContainsFunc(availableEntrypoints, func(ep EntrypointInfo) bool {
		return ep.ScriptName == wfArgs.ScriptName && ep.Name == wfArgs.EntrypointName
	})

	if !entrypointExists {
		http.Error(w, fmt.Sprintf("Cannot clone workflow: script '%s' with entrypoint '%s' is no longer registered. The script may have been removed or renamed.", wfArgs.ScriptName, wfArgs.EntrypointName), http.StatusBadRequest)
		return
	}

	// A clone form without the reservation dropdown is still useful, so unlike
	// the new form this degrades on fetch failure instead of erroring out.
	availableReservations, resErr := m.activeReservationNames(ctx)
	if resErr != nil {
		m.logger.Warn("Failed to get active reservations for clone form", "error", resErr)
	}

	// If user chose not to include nodes, remove node selection
	if !includeNodes {
		wfArgs.NodeSelection = nil
	}

	// Replace any existing cloned-from tags with one pointing to the immediate parent.
	clonedFromTag := fmt.Sprintf("cloned-from:%s", workflowID)
	wfArgs.Tags = slices.DeleteFunc(wfArgs.Tags, func(t string) bool {
		return strings.HasPrefix(t, "cloned-from:")
	})
	wfArgs.Tags = append(wfArgs.Tags, clonedFromTag)

	var availableCategories []string
	if m.categorySelectionEnabled {
		var err error
		availableCategories, err = m.listAvailableCategories(ctx)
		if err != nil {
			m.logger.Error("Failed to get available categories", "error", err)
			htmlutil.WriteInternalServerError(w, r, "An internal server error occurred")
			return
		}
	}

	data := FormPageData{
		Title:                 "Clone Screen Test",
		ModuleConfig:          m.config,
		AvailableEntrypoints:  availableEntrypoints,
		DefaultMaxParallel:    m.config.MaxParallelTests,
		MaxParallelTestsCap:   m.config.MaxParallelTestsCap,
		DefaultRetries:        *m.config.RetryAttempts,
		Links:                 m.externalLinks(),
		CloneConfig:           &wfArgs,
		AvailableReservations: availableReservations,
		MaxTagsPerRun:         MaxTagsPerRun,
		AvailableCategories:   availableCategories,
		SlurmAvailable:        m.slurmProvider != nil,
	}

	m.renderFormTemplate(ctx, w, data)
}

// handleScreenTestStart processes the form submission to start a new ScreenTest workflow
func (m *Module) handleScreenTestStart(w http.ResponseWriter, r *http.Request) {
	// Expect JSON body instead of form data
	var requestData struct {
		ScriptName             string               `json:"script_name"`
		EntrypointName         string               `json:"entrypoint_name"`
		NodeSelection          *NodeSelectionConfig `json:"node_selection"`
		MaxParallelTests       int                  `json:"max_parallel_tests"`
		FixedPhaseConfigs      []FixedPhaseConfig   `json:"fixed_phase_configs"`
		SieveConfig            *SieveConfig         `json:"sieve_config"`
		LaunchArgs             map[string]any       `json:"launch_args"`
		CustomWorkflowIDPrefix string               `json:"custom_workflow_id_prefix"`
		Tags                   []string             `json:"tags"`
		ScriptID               *uuid.UUID           `json:"script_id"`
	}

	if err := json.NewDecoder(r.Body).Decode(&requestData); err != nil {
		http.Error(w, fmt.Sprintf("Invalid JSON data: %v", err), http.StatusBadRequest)
		return
	}

	// Validate required fields
	if requestData.ScriptName == "" || requestData.EntrypointName == "" {
		http.Error(w, "script_name and entrypoint_name are required", http.StatusBadRequest)
		return
	}

	// Validate that tags are specified and well-formed
	if len(requestData.Tags) == 0 {
		http.Error(w, "At least one tag must be specified before launching a screen test", http.StatusBadRequest)
		return
	}
	if len(requestData.Tags) > MaxTagsPerRun {
		http.Error(w, fmt.Sprintf("Too many tags: %d exceeds the maximum of %d", len(requestData.Tags), MaxTagsPerRun), http.StatusBadRequest)
		return
	}
	for _, tag := range requestData.Tags {
		if !isTagValid(tag) {
			http.Error(w, fmt.Sprintf("Invalid tag %q: must be a word or key:value using only letters, numbers, '_' '.' '-' (max %d chars)", tag, tagMaxLength), http.StatusBadRequest)
			return
		}
	}

	// Reject any phase types that are disabled in the module config
	if err := m.checkForDisabledPhaseStrategies(requestData.FixedPhaseConfigs); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	activities := &screentestActivities{module: m}
	result, fetchErr := activities.fetchCandidateNodes(ctx, fetchCandidateNodesArgs{Options: ScreenTestOptions{NodeSelection: requestData.NodeSelection}})
	if fetchErr != nil {
		m.writeNodeFetchError(w, fetchErr)
		return
	}

	if len(result.Nodes) == 0 {
		http.Error(w, "No nodes were found for your node selection. Check your explicit nodes, SLURM reservation, categories, node states, or data hall and try again", http.StatusBadRequest)
		return
	}

	if m.mainStore == nil {
		http.Error(w, "Store not configured", http.StatusInternalServerError)
		return
	}

	// Validate entrypoint exists before proceeding
	entrypointName := createEntrypointName(requestData.EntrypointName)
	if _, err := m.getRegisteredEntrypoint(r.Context(), &EntrypointInfoArgs{scriptID: requestData.ScriptID, scriptName: requestData.ScriptName, entrypointName: entrypointName}); err != nil {
		http.Error(w, fmt.Sprintf("The specified script and workflow does not exist: %v", err), http.StatusBadRequest)
		return
	}

	if temporalutil.ClientFromContext(r.Context()) == nil {
		http.Error(w, "Temporal client not configured", http.StatusInternalServerError)
		return
	}

	// Create options from request
	options := ScreenTestOptions{
		ScriptName:        requestData.ScriptName,
		EntrypointName:    entrypointName,
		ScriptID:          requestData.ScriptID,
		NodeSelection:     requestData.NodeSelection,
		MaxParallelTests:  requestData.MaxParallelTests,
		FixedPhaseConfigs: requestData.FixedPhaseConfigs,
		SieveConfig:       requestData.SieveConfig,
		LaunchArgs:        requestData.LaunchArgs,
		Tags:              requestData.Tags,
	}

	options.RequestedBy = router.UserFromRequest(r)

	// Apply defaults if not specified
	if options.MaxParallelTests <= 0 {
		options.MaxParallelTests = m.config.MaxParallelTests
	}

	// Ensure we have at least one phase configuration
	if len(options.FixedPhaseConfigs) == 0 {
		// Default to a single group phase

		options.FixedPhaseConfigs = []FixedPhaseConfig{
			{
				PhaseName: "Default Phase",
				PhaseType: "single",
			},
		}
	}

	if err := validateDispatchSingleGroupOptions(options); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	listPhaseNames := func(phaseConfigs []FixedPhaseConfig) []string {
		names := []string{}
		for _, p := range phaseConfigs {
			names = append(names, p.PhaseName)
		}
		return names
	}

	scriptID := "latest"
	if options.ScriptID != nil {
		scriptID = options.ScriptID.String()
	}

	// Log the options for debugging
	m.logger.Info("Starting Screen Test workflow",
		"script_name", options.ScriptName,
		"script_id", scriptID,
		"entrypoint", options.EntrypointName,
		"max_parallel", options.MaxParallelTests,
		"phase_count", len(options.FixedPhaseConfigs),
		"phase_names", listPhaseNames(options.FixedPhaseConfigs),
		"sieve_enabled", options.SieveConfig != nil && options.SieveConfig.SieveEnabled)

	workflowID, workflowOptions := prepareScreenTestStart(requestData.CustomWorkflowIDPrefix, options, scriptID)

	we, err := m.tenantWorkflowExecutor.Execute(ctx, temporalutil.ClientFromContext(ctx), workflowexec.TenantStartRequest{
		ID:      workflowexec.LogicalID(workflowID),
		Options: workflowOptions,
	},
		ScreenTestOrchestrationWorkflowName, options)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to start workflow: %v", err), http.StatusInternalServerError)
		return
	}

	// Return workflow ID for status tracking
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"workflow_id": we.GetID(),
		"run_id":      we.GetRunID(),
	})
}

// handlePreviewNodes previews nodes based on selection criteria
func (m *Module) handlePreviewNodes(w http.ResponseWriter, r *http.Request) {
	var nodeSelection NodeSelectionConfig
	if err := json.NewDecoder(r.Body).Decode(&nodeSelection); err != nil {
		http.Error(w, fmt.Sprintf("Invalid JSON data: %v", err), http.StatusBadRequest)
		return
	}

	ctx := r.Context()

	// Create a temporary options struct for the activity
	options := ScreenTestOptions{
		NodeSelection: &nodeSelection,
	}

	// Call the activity directly to preview nodes
	activities := &screentestActivities{module: m}
	result, err := activities.fetchCandidateNodes(ctx, fetchCandidateNodesArgs{Options: options})
	if err != nil {
		m.writeNodeFetchError(w, err)
		return
	}

	// Convert to node list syntax for display
	nodeListSyntax := ""
	if len(result.Nodes) > 0 {
		nodeListSyntax = slurmutil.ConvertToNodeListSyntax(result.Nodes)
	}

	// Return preview data
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"nodes":        result.Nodes,
		"count":        len(result.Nodes),
		"node_list":    nodeListSyntax,
		"sample_nodes": getSampleNodes(result.Nodes, 10), // Show first 10 nodes
	})
}

// writeNodeFetchError returns invalid selections as a 400 carrying the
// message — feedback about the caller's own input — and everything else as a
// generic 500, logging the underlying error instead of echoing internals to
// the client.
func (m *Module) writeNodeFetchError(w http.ResponseWriter, err error) {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.Type() == errTypeInvalidNodeSelection {
		http.Error(w, "Failed to fetch nodes: "+appErr.Message(), http.StatusBadRequest)
		return
	}
	m.logger.Error("Failed to fetch candidate nodes", "error", err)
	http.Error(w, "Failed to fetch nodes", http.StatusInternalServerError)
}

// getSampleNodes returns a sample of nodes for preview
func getSampleNodes(nodes []string, maxSample int) []string {
	if len(nodes) <= maxSample {
		return nodes
	}
	return nodes[:maxSample]
}

// handleCheckNodeConflicts checks if requested nodes are locked by other running screen tests.
// It first clears node locks for workflows that are no longer active (e.g. terminated), so
// stale locks do not block new screen tests.
func (m *Module) handleCheckNodeConflicts(w http.ResponseWriter, r *http.Request) {
	var nodeSelection NodeSelectionConfig
	if err := json.NewDecoder(r.Body).Decode(&nodeSelection); err != nil {
		http.Error(w, fmt.Sprintf("Invalid JSON data: %v", err), http.StatusBadRequest)
		return
	}

	ctx := r.Context()

	// Clear locks for terminated/canceled workflows so they do not block new runs
	if m.pool != nil && temporalutil.ClientFromContext(ctx) != nil {
		if err := ClearInactiveNodeLocksDB(ctx, m.pool, temporalutil.ClientFromContext(ctx), m.logger, m.metrics); err != nil {
			m.logger.Error("Failed to clear inactive node locks before conflict check", "error", err)
			// Continue anyway; CheckNodeConflicts may still allow starting if locks are for dead runs
		}
	}

	// Create a temporary options struct for the activity
	options := ScreenTestOptions{
		NodeSelection: &nodeSelection,
	}

	// Call the activity directly to get candidate nodes
	activities := &screentestActivities{module: m}
	result, err := activities.fetchCandidateNodes(ctx, fetchCandidateNodesArgs{Options: options})
	if err != nil {
		m.writeNodeFetchError(w, err)
		return
	}

	type checkNodeConflictResponse struct {
		Conflicts []ConflictInfo `json:"conflicts"`
	}

	requestedNodes := result.Nodes
	conflicts, err := CheckNodeConflicts(
		ctx,
		m.pool,
		m.logger,
		requestedNodes,
	)
	if err != nil {
		m.logger.Error("Failed to check node conflicts - returning error to prevent false positives", "error", err, "requested_nodes", requestedNodes)
		http.Error(w, "An internal server error occurred while checking node locks", http.StatusInternalServerError)
		return
	}

	// Return conflicts
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(checkNodeConflictResponse{
		Conflicts: conflicts,
	})
}

type (
	statusHandlerUIGroup struct {
		ID       string   `json:"id"`
		Type     string   `json:"type"`
		Status   string   `json:"status"`
		Error    string   `json:"error"`
		Nodes    []string `json:"nodes"`
		NodeList string   `json:"node_list"` // SLURM syntax node list
		Size     int      `json:"size"`
	}

	// PhaseTestSummary holds aggregated test results for a phase, rendered inline in the phase card.
	phaseTestSummary struct {
		NodeCount    int
		TotalTests   int
		PassedTests  int
		FailedTests  int
		SkippedTests int
	}

	statusHandlerUIPhase struct {
		Number      int                    `json:"number"`
		Name        string                 `json:"name"`
		Groups      []statusHandlerUIGroup `json:"groups"`
		IsComplete  bool                   `json:"complete"`
		StartTime   time.Time              `json:"start_time"`
		EndTime     time.Time              `json:"end_time"`
		Duration    string                 `json:"duration"`
		ElapsedTime string                 `json:"elapsed_time"`
		Status      string                 `json:"status"`
		HasTiming   bool                   `json:"has_timing"`
		TestSummary *phaseTestSummary      `json:"test_summary"` // nil when no results available
	}
)

// handleScreenTestStatus displays the status page for a running ScreenTest workflow (tracker-based)
func (m *Module) handleScreenTestStatus(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	ctx := r.Context()

	screenTestRun, err := GetLatestScreenTestRun(ctx, m.pool, workflowID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			htmlutil.WriteNotFound(w, r, fmt.Sprintf("screen test run not found: %s", workflowID))
		} else {
			m.logger.Error("failed to get screen test run", "error", err, "workflow_id", workflowID)
			htmlutil.WriteInternalServerError(w, r, "an internal error occurred")
		}
		return
	}

	runID := screenTestRun.RunID
	orchStatus := string(screenTestRun.Status)

	phases, err := GetPhaseRunsByScreenTestRunID(ctx, m.pool, runID)
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to get phase runs", "error", err, "run_id", runID)
		htmlutil.WriteInternalServerError(w, r, "Failed to get phase runs")
		return
	}

	var uiPhases []statusHandlerUIPhase
	var permanentFailures []FailSummary
	var unconvergedNodes []string
	var processedResultGroups []ResultGroup
	nodeResults := make(map[string]tracker.NodeResult)

	permanentlyFailedMap := make(map[string]bool)
	if err = m.buildPhaseDataForScreenTestRun(runID, phases, &uiPhases, nodeResults, permanentlyFailedMap); err != nil {
		m.logger.Error("failed to convert phases to UI phases", "error", err, "run_id", runID)
		htmlutil.WriteInternalServerError(w, r, "failed to convert phases to UI phases")
		return
	}

	isCompleted := ScreenTestRunStatusCompleted.EqualFold(orchStatus)

	m.logger.Info("Workflow status check",
		"orch_status", orchStatus,
		"is_completed", isCompleted,
	)

	if err = m.parseFailSummariesAndConvergedList(screenTestRun, isCompleted, permanentlyFailedMap, &uiPhases, &permanentFailures, &unconvergedNodes, &processedResultGroups); err != nil {
		m.logger.ErrorContext(r.Context(), "failed to parse fail summaries and converged list", "error", err, "run_id", runID)
		htmlutil.WriteInternalServerError(w, r, "Failed to load phase results")
		return
	}

	// Fetch test results and enrich UIPhases with per-phase test summaries.
	// Each phase card shows: Nodes | Tests | Passed | Failed | Skipped | View Report.
	// Errors are logged but don't fail the request — template guards handle nil.
	var summaryTotalCount int
	var fetchedSummaryCount int
	if m.resultsStore != nil {
		sd, fetchErr := m.getWorkflowSummary(ctx, workflowID)
		summaryTotalCount = sd.TotalCount
		fetchedSummaryCount = len(sd.Summaries)
		if fetchErr != nil {
			m.logger.Error("Failed to get test result summaries via history bridge",
				"error", fetchErr, "workflow_id", workflowID)
		}

		if len(sd.Summaries) > 0 {
			// Enrich UIPhases with per-phase test result summaries.
			// Link each summary to its phase via screentest_history, then aggregate per phase.
			phaseAgg := make(map[int]*phaseTestSummary)
			for _, s := range sd.Summaries {
				gc := sd.GroupCtxMap[s.RunID]
				if gc == nil {
					continue
				}
				agg := phaseAgg[gc.PhaseNumber]
				if agg == nil {
					agg = &phaseTestSummary{}
					phaseAgg[gc.PhaseNumber] = agg
				}
				agg.TotalTests += s.TotalTests
				agg.PassedTests += s.PassedTests
				agg.FailedTests += s.FailedTests
				agg.SkippedTests += s.SkippedTests
			}

			// Count unique nodes per phase from nodesMap
			phaseNodes := make(map[int]map[string]bool)
			for _, s := range sd.Summaries {
				gc := sd.GroupCtxMap[s.RunID]
				if gc == nil {
					continue
				}
				if phaseNodes[gc.PhaseNumber] == nil {
					phaseNodes[gc.PhaseNumber] = make(map[string]bool)
				}
				for _, n := range sd.NodesMap[s.ID] {
					phaseNodes[gc.PhaseNumber][n.Hostname] = true
				}
			}
			for phaseNum, nodes := range phaseNodes {
				if agg := phaseAgg[phaseNum]; agg != nil {
					agg.NodeCount = len(nodes)
				}
			}

			// Attach to UIPhases
			for i := range uiPhases {
				if agg, ok := phaseAgg[uiPhases[i].Number]; ok {
					uiPhases[i].TestSummary = agg
				}
			}
		}
	} else {
		m.logger.Debug("Results store not initialized, test results will not be available")
	}

	tags := tagsToJSON(screenTestRun.Tags)
	scriptID := screenTestRun.ScriptID
	scriptCreatedAt := time.Time{}
	scriptCreatedBy := ""
	if scriptID != nil {
		script, err := m.mainStore.GetScript(ctx, *scriptID)
		if err != nil {
			m.logger.Warn("Failed to get script from database in screen test status handler", "error", err, "script_id", *scriptID)
		} else {
			scriptCreatedAt = script.CreatedAt
			scriptCreatedBy = script.CreatedBy
		}
	}

	var orchStartTime time.Time
	if screenTestRun.StartedAt != nil {
		orchStartTime = *screenTestRun.StartedAt
	}

	// Return data to template
	tenantID := tenant.IdentifierFromContext(ctx)
	data := htmlutil.MapPage{
		"Title":                   "Screen Test Workflow Status",
		"WorkflowID":              workflowID,
		"CloneWithNodesHref":      cloneRunHref(workflowID, true, tenantID),
		"CloneWithoutNodesHref":   cloneRunHref(workflowID, false, tenantID),
		"RunID":                   runID,
		"OrchStatus":              orchStatus,
		"WfArgs":                  *screenTestRun.toScreenTestOptions(),
		"OrchStartTime":           orchStartTime,
		"OrchCompletedAt":         screenTestRun.CompletedAt,
		"Phases":                  uiPhases,
		"FailSummaries":           permanentFailures,
		"ResultGroups":            processedResultGroups,
		"NodeResults":             nodeResults,
		"Links":                   m.externalLinks(),
		"IsCompleted":             isCompleted,
		"IsOrchRunning":           ScreenTestRunStatusRunning.EqualFold(orchStatus),
		"AutoRefresh":             screenTestRun.Status.IsPending(),
		"UnconvergedNodes":        unconvergedNodes,
		"UnconvergedNodeList":     slurmutil.ConvertToNodeListSyntax(unconvergedNodes),
		"TagsJson":                tags,
		"MaxTagsPerRun":           MaxTagsPerRun,
		"ScriptID":                scriptID,
		"ScriptCreatedAt":         scriptCreatedAt,
		"ScriptCreatedBy":         scriptCreatedBy,
		"TotalSummaryCount":       summaryTotalCount,
		"FetchedSummaryCount":     fetchedSummaryCount,
		"SummariesTruncatedCount": max(0, summaryTotalCount-fetchedSummaryCount),
	}

	htmlutil.RenderTemplateWithFuncs(ctx, templateFS, "templates/screen_test_status.html", w, data, template.FuncMap{
		"formatDuration": htmlutil.FormatDuration,
	})
}

// extractUnknownNodesInfoFromPhase extracts and categorizes unknown node information from a phase
func (m *Module) extractUnknownNodesInfoFromPhase(phase *tracker.Phase) PhaseUnknownSummary {
	var unknownGroups []UnknownNodeInfo
	totalUnknown := 0

	// Ensure we have a valid phase
	if phase == nil {
		return PhaseUnknownSummary{
			TotalUnknown:    0,
			UnknownGroups:   []UnknownNodeInfo{},
			HasUnknownNodes: false,
		}
	}

	// Get UnusedUnknown nodes from the phase
	if len(phase.UnusedUnknown) > 0 {
		unknownGroups = append(unknownGroups, UnknownNodeInfo{
			Reason:      "Could not form valid groups",
			Nodes:       phase.UnusedUnknown,
			NodeList:    slurmutil.ConvertToNodeListSyntax(phase.UnusedUnknown),
			Count:       len(phase.UnusedUnknown),
			IsPermanent: false,
		})
		totalUnknown += len(phase.UnusedUnknown)
	}

	// Get permanently failed nodes from this specific phase's NodeResults
	var permanentlyFailed []string
	for node, result := range phase.NodeResults {
		if result.PermanentFailureReason != "" {
			permanentlyFailed = append(permanentlyFailed, node)
		}
	}

	// Create unknown node info for permanently failed nodes in this phase
	if len(permanentlyFailed) > 0 {
		unknownGroups = append(unknownGroups, UnknownNodeInfo{
			Reason:      "Permanently failed in this phase",
			Nodes:       permanentlyFailed,
			NodeList:    slurmutil.ConvertToNodeListSyntax(permanentlyFailed),
			Count:       len(permanentlyFailed),
			IsPermanent: true,
		})
		totalUnknown += len(permanentlyFailed)
	}

	// Sort unknown groups by type (permanent failures first, then others)
	sort.Slice(unknownGroups, func(i, j int) bool {
		if unknownGroups[i].IsPermanent != unknownGroups[j].IsPermanent {
			return unknownGroups[i].IsPermanent // permanent failures first
		}
		return unknownGroups[i].Reason < unknownGroups[j].Reason
	})

	return PhaseUnknownSummary{
		TotalUnknown:    totalUnknown,
		UnknownGroups:   unknownGroups,
		HasUnknownNodes: len(unknownGroups) > 0,
	}
}

func (m *Module) getRegisteredEntrypoint(ctx context.Context, args *EntrypointInfoArgs) (*scriptrt.Entrypoint, error) {
	var entrypoints []*store.Entrypoint
	var err error
	if args.scriptID != nil {
		entrypoints, err = m.mainStore.GetEntrypointsByScriptID(ctx, *args.scriptID, ScreenTestEntrypoint)
	} else {
		entrypoints, err = m.mainStore.GetEntrypoints(ctx, ScreenTestEntrypoint)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get entrypoints: %w", err)
	}

	discoveredEps := make([][2]string, 0, len(entrypoints))
	for _, e := range entrypoints {
		discoveredEps = append(discoveredEps, [2]string{e.Script.Name, e.Name})
		if (args.scriptID == nil && e.Script.Name == args.scriptName && e.Name == args.entrypointName) || (args.scriptID != nil && e.Name == args.entrypointName) {
			return m.wfOps.LoadEntrypoint(ctx, e)
		}
	}
	return nil, fmt.Errorf("entrypoint %s not found. discovered entrypoints: %v", args.entrypointName, discoveredEps)
}

func (m *Module) getLaunchArgsConfig(ctx context.Context, args *EntrypointInfoArgs) (*LaunchArgsConfig, error) {
	entrypoint, err := m.getRegisteredEntrypoint(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("failed to get entrypoint: %w", err)
	}
	launchArgsConfig, err := scriptrt.GetOptionalEntrypointOpt[LaunchArgsConfig](entrypoint, ScreenTestLaunchArgsOptionsKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get launch args config: %w", err)
	}
	return launchArgsConfig, nil
}

func (m *Module) getPresetConfig(ctx context.Context, args *EntrypointInfoArgs) (*PresetConfig, error) {
	entrypoint, err := m.getRegisteredEntrypoint(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("failed to get entrypoint: %w", err)
	}
	presetConfig, err := scriptrt.GetOptionalEntrypointOpt[*PresetConfig](entrypoint, ScreenTestPresetOptionsKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get preset config: %w", err)
	}
	return *presetConfig, nil
}

// generateScreenTestWorkflowID creates a workflow ID for screen test (orchestration) workflows
func generateScreenTestWorkflowID(prefix, scriptName, entrypointName string) string {
	return generateScreenTestWorkflowIDWithTimestamp(screenTestWorkflowNaming{Prefix: prefix}, scriptName, entrypointName, func() int64 { return time.Now().Unix() })
}

func generateScreenTestWorkflowIDWithTimestamp(naming screenTestWorkflowNaming, scriptName, entrypointName string, timeFunc func() int64) string {
	if naming.PipelineName != "" {
		// Keep both validator coordinates: one script can expose multiple
		// entrypoints, even when dispatch suites usually share one.
		return fmt.Sprintf("screen-test-%s-%s-%s-%s-%d", naming.PipelineName, scriptName, entrypointName, naming.PhaseName, timeFunc())
	}
	prefix := naming.Prefix
	if prefix == "" {
		prefix = scriptName
	}
	return fmt.Sprintf("screen-test-%s-%s-%d", prefix, entrypointName, timeFunc())
}

// Dynamic per-tenant runtimes serving UI requests have no worker task queue,
// so screen tests must target the shared script-workflow queue.
func prepareScreenTestStart(prefix string, options ScreenTestOptions, scriptID string) (string, client.StartWorkflowOptions) {
	return generateScreenTestWorkflowID(prefix, options.ScriptName, options.EntrypointName), client.StartWorkflowOptions{
		TaskQueue: core.ScriptWorkflowName,
		Memo: map[string]interface{}{
			MemoKeyScriptName:     options.ScriptName,
			MemoKeyEntrypointName: options.EntrypointName,
			MemoKeyScriptID:       scriptID,
		},
	}
}

// extractEntrypointNameFromWorkflowID extracts thee entrypoint name from a screen test (orchestration) workflow ID using cheesy hyphen slitting
func extractEntrypointNameFromWorkflowID(workflowID string) (entrypointName string, err error) {
	parts := strings.Split(workflowID, "-")
	if len(parts) < 4 { // screen-test-script-entrypoint-timestamp
		return "", fmt.Errorf("invalid workflow ID \"%s\" must contain at least hyphen-separated 4 parts", workflowID)
	}

	// Reconstruct entrypoint name (parts[3])
	entrypointName = parts[len(parts)-2]

	return entrypointName, nil
}

// extractScriptAndEntrypointFromMemo extracts script name and entrypoint name from Temporal workflow Memo fields
func extractScriptAndEntrypointFromMemo(memo *common.Memo) (scriptName, entrypointName string) {
	if memo == nil || memo.Fields == nil {
		return "", ""
	}

	// Extract ScriptName from memo
	if scriptField, ok := memo.Fields[MemoKeyScriptName]; ok && scriptField != nil {
		var val string
		if err := temporalcodec.FromPayload(scriptField, &val); err == nil {
			scriptName = val
		}
	}

	// Extract EntrypointName from memo
	if entrypointField, ok := memo.Fields[MemoKeyEntrypointName]; ok && entrypointField != nil {
		var val string
		if err := temporalcodec.FromPayload(entrypointField, &val); err == nil {
			entrypointName = val
		}
	}

	return scriptName, entrypointName
}

func (m *Module) handleScreenTestTags(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	search := r.URL.Query().Get("search")
	limitStr := r.URL.Query().Get("limit")
	var limit int
	if limitStr != "" {
		var err error
		limit, err = strconv.Atoi(limitStr)
		if err != nil {
			http.Error(w, fmt.Sprintf("Invalid limit: %v", err), http.StatusBadRequest)
			return
		}
	}
	// Get a list of tags for auto-completion
	tags, err := GetTags(ctx, m.pool, GetTagsOptions{
		Search: search,
		Limit:  limit,
	})
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to get tags: %v", err), http.StatusInternalServerError)
		return
	}

	// serialize tags to JSON
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"tags": tags,
	})
}

func (m *Module) handleUpdateScreenTestTags(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	runID := r.PathValue("runID")
	if runID == "" {
		http.Error(w, "RunID is required to be non-empty", http.StatusBadRequest)
		return
	}
	type requestBody struct {
		Tags []string `json:"tags"`
	}
	requestData := requestBody{}
	if err := json.NewDecoder(r.Body).Decode(&requestData); err != nil {
		http.Error(w, fmt.Sprintf("Invalid input JSON: %v", err), http.StatusBadRequest)
		return
	}

	if len(requestData.Tags) > MaxTagsPerRun {
		http.Error(w, fmt.Sprintf("Too many tags: %d exceeds the maximum of %d", len(requestData.Tags), MaxTagsPerRun), http.StatusBadRequest)
		return
	}
	for _, tag := range requestData.Tags {
		if !isTagValid(tag) {
			http.Error(w, fmt.Sprintf("Invalid tag %q: must be a word or key:value using only letters, numbers, '_' '.' '-' (max %d chars)", tag, tagMaxLength), http.StatusBadRequest)
			return
		}
	}

	// update tags for the screen test run
	err := UpdateScreenTestRunTags(ctx, m.pool, runID, requestData.Tags)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to update screen test run tags: %v", err), http.StatusInternalServerError)
		return
	}

	// return success
	w.Header().Set("Content-Type", "application/json")
}

func (m *Module) handleToggleSubscription(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	runID := r.PathValue("runID")
	if runID == "" {
		http.Error(w, "runID is required", http.StatusBadRequest)
		return
	}

	userEmail := router.UserFromRequest(r)
	if userEmail == store.DefaultUser {
		m.logger.Warn("unauthenticated subscribe attempt", "run_id", runID)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	subscribed, err := ToggleSubscription(ctx, m.pool, userEmail, runID)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to toggle subscription: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"subscribed": subscribed,
	})
}

const tagMaxLength = 128

var (
	tagFormatRegex = regexp.MustCompile(`^[A-Za-z0-9_.\-]+(:[A-Za-z0-9._\-]+)?$`)
	dotsOnlyRegex  = regexp.MustCompile(`^\.+$`)
)

func isTagValid(tag string) bool {
	t := strings.TrimSpace(tag)
	if len(t) == 0 || len(t) > tagMaxLength {
		return false
	}
	if !tagFormatRegex.MatchString(t) {
		return false
	}
	parts := strings.SplitN(t, ":", 2)
	for _, part := range parts {
		if len(part) == 0 || dotsOnlyRegex.MatchString(part) {
			return false
		}
	}
	return true
}

func tagsToJSON(tags []string) string {
	json, err := json.Marshal(tags)
	if err != nil {
		return ""
	}
	return string(json)
}

// handleScreenTestReport generates and displays a detailed HTML report for test results.
// This opens in a new tab and shows comprehensive failure analysis, metrics, and artifacts.
func (m *Module) handleScreenTestReport(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	ctx := r.Context()
	userID := router.UserFromRequest(r)

	activeTestType := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("testType")))
	activeTestName := strings.TrimSpace(r.URL.Query().Get("testName"))
	if activeTestType != "" && !results.IsValidTestType(activeTestType) {
		http.Error(w, fmt.Sprintf("invalid testType %q", activeTestType), http.StatusBadRequest)
		return
	}

	// Log report access for audit trail
	m.logger.Info("User accessed screen test report", "user", userID, "workflow_id", workflowID)

	screenTestRun, err := GetLatestScreenTestRun(ctx, m.pool, workflowID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			htmlutil.WriteNotFound(w, r, fmt.Sprintf("screen test run not found: %s", workflowID))
		} else {
			m.logger.Error("failed to get screen test run", "error", err, "workflow_id", workflowID)
			htmlutil.WriteInternalServerError(w, r, "an internal error occurred")
		}
		return
	}

	// Fetch test result summaries and per-summary detail from database via history bridge.
	// Errors are logged but don't fail the request — the report page renders available data
	// even when some queries fail (template guards and HasResultsData/ResultsDataLoadError handle nil).
	var reportBlocks []ReportBlock
	var resultsDataLoadError bool
	var summaryTotalCount int
	var fetchedSummaryCount int
	var availableTestTypes []string
	sd := &workflowSummary{
		NodesMap:    map[int64][]*results.NodeWithStatus{},
		GroupCtxMap: map[string]*results.GroupContext{},
	}

	if m.resultsStore != nil {
		var fetchErr error
		sd, fetchErr = m.getWorkflowSummary(ctx, workflowID)
		summaryTotalCount = sd.TotalCount
		fetchedSummaryCount = len(sd.Summaries)
		if fetchErr != nil {
			m.logger.Error("Failed to get test result summaries for report",
				"error", fetchErr, "workflow_id", workflowID)
			resultsDataLoadError = true
		}

		if len(sd.Summaries) > 0 {
			failedMap, fErr := m.resultsStore.GetFailedTestNamesForSummaries(ctx, sd.SummaryIDs)
			if fErr != nil {
				m.logger.Error("Failed to batch get failed test names for report",
					"error", fErr, "workflow_id", workflowID)
				failedMap = map[int64][]string{}
				resultsDataLoadError = true
			}

			resultsMap, rErr := m.resultsStore.GetResults(ctx, sd.SummaryIDs)
			if rErr != nil {
				m.logger.Error("Failed to batch get test results for report",
					"error", rErr, "workflow_id", workflowID)
				resultsMap = map[int64][]*results.ScreentestRunResult{}
				resultsDataLoadError = true
			}

			failuresMap, fErr2 := m.resultsStore.GetFailures(ctx, sd.SummaryIDs)
			if fErr2 != nil {
				m.logger.Error("Failed to batch get failure details for report",
					"error", fErr2, "workflow_id", workflowID)
				failuresMap = map[int64][]*results.ScreentestTestFailure{}
				resultsDataLoadError = true
			}

			artifactsMap, aErr := m.resultsStore.GetArtifactsForSummaries(ctx, sd.SummaryIDs)
			if aErr != nil {
				m.logger.Error("Failed to batch get artifacts for report",
					"error", aErr, "workflow_id", workflowID)
				artifactsMap = map[int64][]*results.ScreentestRunArtifact{}
				resultsDataLoadError = true
			}

			for _, s := range sd.Summaries {
				artifacts := artifactsMap[s.ID]
				summaryResults := resultsMap[s.ID]
				resultsByID := make(map[int64]*results.ScreentestRunResult, len(summaryResults))
				for _, r := range summaryResults {
					resultsByID[r.ID] = r
				}
				extensionsJSON, extErr := prettyExtensions(s.Extensions)
				if extErr != nil {
					m.logger.Error("Failed to format screentest extensions for report",
						"error", extErr, "workflow_id", workflowID, "summary_id", s.ID, "run_id", s.RunID)
				}
				block := ReportBlock{
					Summary:            s,
					FailedTests:        failedMap[s.ID],
					AllFailures:        failuresMap[s.ID],
					ArtifactGroups:     groupArtifacts(ctx, artifacts, resultsByID),
					TotalArtifactCount: len(artifacts),
					ExtensionsJSON:     extensionsJSON,
				}
				if s.OverallPassed {
					block.TestResultsList = summaryResults
				}
				reportBlocks = append(reportBlocks, block)
			}
		}
	}

	// Enrich blocks with node data and group context, then build grouped sections.
	// sd.NodesMap and sd.GroupCtxMap are reused here — no second fetch needed.
	var reportSections []ReportTypeSection
	if len(reportBlocks) > 0 {
		// Build enriched blocks
		enriched := make([]ReportBlockEnriched, len(reportBlocks))
		swf := make([]SummaryWithFailures, len(reportBlocks))
		for i, b := range reportBlocks {
			nodes := sd.NodesMap[b.Summary.ID]
			var failedNodes []string
			for _, n := range nodes {
				if n.HostStatus != "" && n.HostStatus != results.StatusPassed && n.HostStatus != results.StatusSkipped {
					failedNodes = append(failedNodes, n.Hostname)
				}
			}
			sort.Strings(failedNodes)

			var nodeVals []results.NodeWithStatus
			for _, n := range nodes {
				nodeVals = append(nodeVals, *n)
			}

			eb := ReportBlockEnriched{
				ReportBlock: b,
				Nodes:       nodeVals,
				FailedNodes: failedNodes,
				GroupCtx:    sd.GroupCtxMap[b.Summary.RunID],
			}

			if b.Summary.TotalTests > 0 && !b.Summary.OverallPassed {
				tableHTML, tblErr := m.renderTestDetailsTableHTML(ctx, &reportTestDetailsTableParams{
					SummaryID:      b.Summary.ID,
					WorkflowID:     workflowID,
					TestType:       b.Summary.TestType,
					TestNameFilter: activeTestName,
				})
				if tblErr != nil {
					m.logger.Error("Failed to render test details table",
						"error", tblErr, "summary_id", b.Summary.ID)
					eb.TestDetailsTableHTML = template.HTML(
						`<nve-card><nve-card-content><span nve-text="body sm muted">Failed to load test details table.</span></nve-card-content></nve-card>`)
				} else {
					eb.TestDetailsTableHTML = tableHTML
				}
			}

			enriched[i] = eb
			swf[i] = SummaryWithFailures{
				Summary:     b.Summary,
				FailedTests: b.FailedTests,
			}
		}

		// Group into sections by test type
		aggregates := aggregateByTestType(swf, sd.NodesMap)
		aggByType := make(map[string]TestTypeAggregate)
		for _, a := range aggregates {
			aggByType[a.TestType] = a
		}

		sectionMap := make(map[string]*ReportTypeSection)
		for _, eb := range enriched {
			tt := eb.Summary.TestType
			sec, exists := sectionMap[tt]
			if !exists {
				agg := aggByType[tt]
				sec = &ReportTypeSection{
					TestType:  tt,
					Aggregate: agg,
				}
				sectionMap[tt] = sec
			}
			sec.Blocks = append(sec.Blocks, eb)
		}

		// Fetch per-test per-node data for building type-specific views
		testNodeData, tnErr := m.resultsStore.GetTestResultsWithNodes(ctx, sd.SummaryIDs)
		if tnErr != nil {
			m.logger.Error("Failed to get test results with nodes",
				"error", tnErr, "workflow_id", workflowID)
		}

		// Group test-node data by summary ID for per-section use
		testNodeBySummary := make(map[int64][]*results.TestResultWithNode)
		for _, tn := range testNodeData {
			testNodeBySummary[tn.SummaryID] = append(testNodeBySummary[tn.SummaryID], tn)
		}

		// Every test type carries a run recommendation: analysis is dispatched per
		// non-passing summary with no type filter.
		// A read error is a real failure (distinct from the valid empty-result
		// case), so propagate it rather than render a silently incomplete report.
		var analysesMap map[int64]*RunAnalysisRow
		if m.runAnalysisStore != nil {
			var aErr error
			analysesMap, aErr = m.runAnalysisStore.GetRunAnalysesForNonPassingSummaries(ctx, sd.SummaryIDs)
			if aErr != nil {
				m.logger.Error("Failed to get run analyses for report",
					"error", aErr, "workflow_id", workflowID)
				htmlutil.WriteInternalServerError(w, r, "an internal error occurred")
				return
			}
		}

		// PRISM enrichment for the non-SNST accordions. Keyed by failure rather
		// than by node: the accordion lists failures and never shows a hostname,
		// and the node-joined batch read fans out one row per failing node —
		// ~9x on MNST and ~18x on MRST/WLST, which have no per-host breakdown at
		// all so every node inherits the test-level status.
		var classByFailure map[int64]*results.FailureClassification
		var operatorByFailure map[int64]string
		if m.classificationStore != nil {
			var failureIDs []int64
			for tt, sec := range sectionMap {
				if tt == "SNST" {
					continue
				}
				for _, b := range sec.Blocks {
					for _, f := range b.AllFailures {
						failureIDs = append(failureIDs, f.ID)
					}
				}
			}
			var cErr error
			classByFailure, cErr = m.classificationStore.GetClassificationsByFailureIDs(ctx, failureIDs)
			if cErr != nil {
				m.logger.Error("Failed to get classifications for report",
					"error", cErr, "workflow_id", workflowID)
				htmlutil.WriteInternalServerError(w, r, "an internal error occurred")
				return
			}
			operatorByFailure, cErr = m.classificationStore.GetOperatorCategoriesForFailures(ctx, failureIDs)
			if cErr != nil {
				m.logger.Error("Failed to get operator corrections for report",
					"error", cErr, "workflow_id", workflowID)
				htmlutil.WriteInternalServerError(w, r, "an internal error occurred")
				return
			}
		}

		// Build sections and populate type-specific views
		for _, a := range aggregates {
			sec, ok := sectionMap[a.TestType]
			if !ok {
				continue
			}

			// Collect all test-node data for this test type's summaries
			var typeData []*results.TestResultWithNode
			for _, block := range sec.Blocks {
				typeData = append(typeData, testNodeBySummary[block.Summary.ID]...)
			}

			if a.TestType == "SNST" {
				sec.Matrix = buildNodeTestMatrix(typeData)
				sec.RunRec = buildRunRecommendationCard(sec.Blocks, analysesMap)
			} else {
				// Per block, not per section: a section holds one block per group
				// and each carries its own analysis, so a single section-level
				// chip would have to pick one arbitrarily. The accordion this
				// renders into only appears for blocks that have failures, which
				// is the same passing-run exclusion the SNST card makes.
				for i := range sec.Blocks {
					b := &sec.Blocks[i]
					if len(b.AllFailures) == 0 {
						continue
					}
					b.FailureAnalysis = make(map[int64]failureAnalysisView, len(b.AllFailures))
					// Counts come from the analysis rows so a failure is labelled
					// identically in the header and the row beneath it.
					counts := make(map[string]int, len(b.AllFailures))
					for _, f := range b.AllFailures {
						a := newFailureAnalysisView(newTestFailureAnalysis(f, classByFailure[f.ID], operatorByFailure[f.ID], m.classifierFlagsFromConfig(), m.config.CorrectionCaptureEnabled))
						b.FailureAnalysis[f.ID] = a
						if a.Classified {
							counts[a.Category]++
						} else {
							counts[a.Pending]++
						}
					}
					b.FailureCategories = counts
					b.ExpandedFailureID = defaultOpenFailure(b.AllFailures, b.FailureAnalysis)
					// A missing analysis renders as "pending", and a run overridden
					// to PASSED shouldn't be advertising an action — the same two
					// exclusions buildRunRecommendationCard makes for SNST.
					if ra := analysesMap[b.Summary.ID]; ra != nil && !b.Summary.OverallPassed {
						b.RunRecChip = runRecommendationChip(ra)
						b.RunRecReasoning = runReasoningCell(ra)
					}
				}
			}

			reportSections = append(reportSections, *sec)
		}

		// Sort sections by phase number (ascending) to match the pipeline progression:
		// SNST (Phase 1) → MNST (Phase 2) → MRST → WLST.
		// Nodes pass through phases sequentially, so the report should follow the same order.
		sort.SliceStable(reportSections, func(i, j int) bool {
			pi, pj := 9999, 9999
			if len(reportSections[i].Blocks) > 0 && reportSections[i].Blocks[0].GroupCtx != nil {
				pi = reportSections[i].Blocks[0].GroupCtx.PhaseNumber
			}
			if len(reportSections[j].Blocks) > 0 && reportSections[j].Blocks[0].GroupCtx != nil {
				pj = reportSections[j].Blocks[0].GroupCtx.PhaseNumber
			}
			return pi < pj
		})

		// Collect available test types before filtering (always show all type buttons in the UI).
		availableTestTypes = make([]string, 0, len(reportSections))
		for _, sec := range reportSections {
			availableTestTypes = append(availableTestTypes, sec.TestType)
		}

		// Apply testType filter.
		if activeTestType != "" {
			var f []ReportTypeSection
			for _, sec := range reportSections {
				if sec.TestType == activeTestType {
					f = append(f, sec)
				}
			}
			reportSections = f
		}

		// Apply testName filter: drop blocks with no matching test results,
		// filter failures/failed-test-names to match, and filter SNST matrix columns.
		if activeTestName != "" {
			lower := strings.ToLower(activeTestName)
			var filteredSections []ReportTypeSection
			for _, sec := range reportSections {
				var filteredBlocks []ReportBlockEnriched
				for _, b := range sec.Blocks {
					var matchResults []*results.ScreentestRunResult
					for _, res := range b.TestResultsList {
						if strings.Contains(strings.ToLower(res.TestName), lower) {
							matchResults = append(matchResults, res)
						}
					}
					var matchFailures []*results.ScreentestTestFailure
					for _, f := range b.AllFailures {
						if strings.Contains(strings.ToLower(f.TestName), lower) {
							matchFailures = append(matchFailures, f)
						}
					}
					var matchFailed []string
					for _, name := range b.FailedTests {
						if strings.Contains(strings.ToLower(name), lower) {
							matchFailed = append(matchFailed, name)
						}
					}
					// TestResultsList is only populated for a run that passed, so
					// keying the drop on it alone dropped every failed run and hid
					// the failure accordions the filter is most useful for.
					if len(matchResults) == 0 && len(matchFailures) == 0 && len(matchFailed) == 0 {
						continue
					}
					// Recount from the same analysis rows the unfiltered pass used,
					// so a filtered view keeps the vocabulary of an unfiltered one.
					cats := make(map[string]int, len(matchFailures))
					for _, f := range matchFailures {
						if a, ok := b.FailureAnalysis[f.ID]; ok {
							if a.Classified {
								cats[a.Category]++
							} else {
								cats[a.Pending]++
							}
						}
					}
					b.TestResultsList = matchResults
					b.AllFailures = matchFailures
					b.FailedTests = matchFailed
					b.FailureCategories = cats
					// Recompute here too: the unfiltered pick may have been filtered
					// out, which would leave the accordion with nothing open.
					b.ExpandedFailureID = defaultOpenFailure(matchFailures, b.FailureAnalysis)
					filteredBlocks = append(filteredBlocks, b)
				}
				if len(filteredBlocks) == 0 {
					continue
				}
				sec.Blocks = filteredBlocks
				if sec.Matrix != nil {
					sec.Matrix = filterNodeTestMatrix(sec.Matrix, activeTestName)
				}
				// Recompute aggregate from the filtered blocks so the section
				// header counts (TotalTests, PassedGroups, etc.) stay accurate.
				sec.Aggregate = recomputeAggregate(sec.Aggregate, filteredBlocks)
				filteredSections = append(filteredSections, sec)
			}
			reportSections = filteredSections
		}
	}

	// Use the first summary for header-level display (TYPE, timestamp in the report header).
	var firstSummary *results.ScreentestRunSummary
	if len(reportSections) > 0 && len(reportSections[0].Blocks) > 0 {
		firstSummary = reportSections[0].Blocks[0].Summary
	}

	var orchStartTime time.Time
	if screenTestRun.StartedAt != nil {
		orchStartTime = *screenTestRun.StartedAt
	}

	// Prepare report data
	data := htmlutil.MapPage{
		"Title":                    "Screen Test Detailed Report",
		"WorkflowID":               workflowID,
		"RunID":                    screenTestRun.RunID,
		"OrchStatus":               string(screenTestRun.Status),
		"OrchStartTime":            orchStartTime,
		"OrchCompletedAt":          screenTestRun.CompletedAt,
		"WfArgs":                   *screenTestRun.toScreenTestOptions(),
		"ResultsDataLoadError":     resultsDataLoadError,
		"TestResults":              firstSummary,
		"ReportSections":           reportSections,
		"Links":                    m.externalLinks(),
		"HasResultsData":           len(availableTestTypes) > 0,
		"ReportGenerated":          time.Now(),
		"TotalSummaryCount":        summaryTotalCount,
		"FetchedSummaryCount":      fetchedSummaryCount,
		"SummariesTruncatedCount":  max(0, summaryTotalCount-fetchedSummaryCount),
		"ActiveTestTypeFilter":     activeTestType,
		"ActiveTestNameFilter":     activeTestName,
		"AvailableTestTypes":       availableTestTypes,
		"CorrectionCaptureEnabled": m.config.CorrectionCaptureEnabled,
	}

	// Render the report template
	htmlutil.RenderTemplateWithFuncs(ctx, templateFS, "templates/screen_test_report.html", w, data, reportTemplateFuncs())
}

// reportTemplateFuncs is the func map screen_test_report.html needs. It is a
// function so the render path and the template test cannot drift apart — the
// template fails at execution, not compile time, on a missing func.
func reportTemplateFuncs() template.FuncMap {
	return template.FuncMap{
		"formatDuration":                 htmlutil.FormatDuration,
		"hasS3Location":                  hasS3Location,
		"shortHostname":                  shortHostname,
		"correctionCategoryOptions":      correctionCategoryOptions,
		"correctionClientConfig":         correctionClientConfigJSON,
		"failureCategorySlotForAnalysis": failureCategorySlotForAnalysis,
		"categoryCounts":                 accordionCategoryCounts,
		"correctionControls":             correctionControls,
	}
}

const presignedURLExpiry = 1 * time.Hour

func (m *Module) redirectToPresignedURL(w http.ResponseWriter, r *http.Request, objectPath string) {
	presigned, err := m.presignReadURL(r.Context(), objectPath, presignedURLExpiry)
	if err != nil {
		m.logger.Error("failed to generate presigned URL", "error", err, "path", objectPath)
		htmlutil.WriteInternalServerError(w, r, "failed to generate download URL")
		return
	}
	http.Redirect(w, r, presigned.URL, http.StatusFound)
}

// presignReadURL is the one place a read link for an object-store path is
// minted, so the report redirects, the artifact proxy and the JSON API hand
// out the same kind of link.
func (m *Module) presignReadURL(ctx context.Context, objectPath string, ttl time.Duration) (*objectstore.PresignedRequest, error) {
	presigned, err := m.presignedURLProvider.CreateReadOnlyPresignedURLDirect(ctx, objectPath, ttl, m.logger)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}
	if presigned.URL == "" {
		return nil, errors.New("presigned URL is empty")
	}
	return presigned, nil
}

func (m *Module) handleResultJSON(w http.ResponseWriter, r *http.Request) {
	if m.presignedURLProvider == nil {
		http.Error(w, "object storage not configured", http.StatusServiceUnavailable)
		return
	}

	summaryID, err := strconv.ParseInt(r.PathValue("summaryID"), 10, 64)
	if err != nil || summaryID <= 0 {
		http.Error(w, "invalid summary ID", http.StatusBadRequest)
		return
	}

	summary, err := m.resultsStore.GetSummaryByID(r.Context(), summaryID)
	if errors.Is(err, results.ErrSummaryNotFound) {
		http.Error(w, "summary not found", http.StatusNotFound)
		return
	}
	if err != nil {
		m.logger.Error("failed to get summary", "error", err, "summary_id", summaryID)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if summary.ResultPath == "" {
		http.Error(w, "no result JSON available for this summary", http.StatusNotFound)
		return
	}

	// Stream rather than redirect, so the report page can read the original
	// bytes from its own origin.
	resp, err := m.fetchRunArtifactByLocation(r.Context(), summary.ResultPath)
	if err != nil {
		m.logger.Error("failed to fetch result JSON from object storage", "error", err, "summary_id", summaryID)
		http.Error(w, "failed to fetch result JSON from storage", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	// An unknown length would require buffering to reject oversized JSON before streaming.
	if resp.ContentLength < 0 {
		m.logger.Warn("result JSON size is unavailable", "summary_id", summaryID)
		http.Error(w, "result JSON size is unavailable", http.StatusBadGateway)
		return
	}
	if resp.ContentLength > results.MaxResultFileSizeBytes {
		m.logger.Warn("result JSON exceeds the size limit", "summary_id", summaryID, "size_bytes", resp.ContentLength)
		http.Error(w, "result JSON exceeds the size limit", http.StatusBadGateway)
		return
	}

	m.streamArtifact(w, resp, path.Base(summary.ResultPath), "inline")
}

func (m *Module) handleArtifactDownload(w http.ResponseWriter, r *http.Request) {
	if m.presignedURLProvider == nil {
		htmlutil.WriteServiceUnavailable(w, r, "object storage not configured")
		return
	}
	if m.resultsStore == nil {
		htmlutil.WriteServiceUnavailable(w, r, "results store not configured")
		return
	}

	resultID, err := strconv.ParseInt(r.PathValue("resultID"), 10, 64)
	if err != nil || resultID <= 0 {
		http.Error(w, "invalid result ID", http.StatusBadRequest)
		return
	}

	artifactPath, err := m.resultsStore.GetArtifactPathByResultID(r.Context(), resultID)
	if errors.Is(err, results.ErrResultNotFound) {
		htmlutil.WriteNotFound(w, r, "result not found")
		return
	}
	if err != nil {
		m.logger.Error("failed to get artifact path", "error", err, "result_id", resultID)
		htmlutil.WriteInternalServerError(w, r, "Failed to get artifact path")
		return
	}
	if artifactPath == "" {
		htmlutil.WriteNotFound(w, r, "no artifact available for this result")
		return
	}

	// Stream through Remediation Orchestrator with an attachment disposition rather than
	// redirecting to the presigned URL: a 302 to object storage renders inline
	// in the browser (e.g. JSON), which defeats the download action. The
	// attachment header can only be set on a response we serve ourselves.
	resp, err := m.fetchRunArtifactByLocation(r.Context(), artifactPath)
	if err != nil {
		m.logger.Error("failed to fetch artifact from object storage", "error", err, "result_id", resultID)
		http.Error(w, "failed to fetch artifact from storage", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	m.streamArtifact(w, resp, path.Base(artifactPath), "attachment")
}

// handleArtifactView streams a result's artifact inline (new-tab view) rather
// than redirecting to a download, mirroring handleRunArtifactView but keyed on
// a result ID since the SNST matrix only carries result IDs, not artifact IDs.
func (m *Module) handleArtifactView(w http.ResponseWriter, r *http.Request) {
	if m.presignedURLProvider == nil {
		htmlutil.WriteServiceUnavailable(w, r, "object storage not configured")
		return
	}
	if m.resultsStore == nil {
		htmlutil.WriteServiceUnavailable(w, r, "results store not configured")
		return
	}

	resultID, err := strconv.ParseInt(r.PathValue("resultID"), 10, 64)
	if err != nil || resultID <= 0 {
		http.Error(w, "invalid result ID", http.StatusBadRequest)
		return
	}

	artifactPath, err := m.resultsStore.GetArtifactPathByResultID(r.Context(), resultID)
	if errors.Is(err, results.ErrResultNotFound) {
		htmlutil.WriteNotFound(w, r, "result not found")
		return
	}
	if err != nil {
		m.logger.Error("failed to get artifact path", "error", err, "result_id", resultID)
		htmlutil.WriteInternalServerError(w, r, "Failed to get artifact path")
		return
	}
	// v1 (SNST) artifact paths are relative object keys, not s3:// URIs, so we
	// only reject the empty case — mirroring handleArtifactDownload. parsePath
	// resolves a relative key against the default bucket.
	if artifactPath == "" {
		htmlutil.WriteNotFound(w, r, "no artifact available for this result")
		return
	}

	resp, err := m.fetchRunArtifactByLocation(r.Context(), artifactPath)
	if err != nil {
		m.logger.Error("failed to fetch artifact from object storage", "error", err, "result_id", resultID)
		http.Error(w, "failed to fetch artifact from storage", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	m.streamArtifact(w, resp, path.Base(artifactPath), "inline")
}

func hasS3Location(loc string) bool { return strings.HasPrefix(loc, "s3://") }

func shortHostname(h string) string { return parser.ShortHostname(h) }

func (m *Module) handleRunArtifactDownload(w http.ResponseWriter, r *http.Request) {
	if m.presignedURLProvider == nil {
		htmlutil.WriteServiceUnavailable(w, r, "object storage not configured")
		return
	}
	if m.resultsStore == nil {
		htmlutil.WriteServiceUnavailable(w, r, "results store not configured")
		return
	}

	artifactID, err := strconv.ParseInt(r.PathValue("artifactID"), 10, 64)
	if err != nil || artifactID <= 0 {
		http.Error(w, "invalid artifact ID", http.StatusBadRequest)
		return
	}

	artifact, err := m.resultsStore.GetArtifactByID(r.Context(), artifactID)
	if errors.Is(err, results.ErrArtifactNotFound) {
		htmlutil.WriteNotFound(w, r, "artifact not found")
		return
	}
	if err != nil {
		m.logger.Error("failed to get artifact", "error", err, "artifact_id", artifactID)
		htmlutil.WriteInternalServerError(w, r, "Failed to get artifact")
		return
	}
	if !hasS3Location(artifact.Location) {
		htmlutil.WriteNotFound(w, r, "artifact download not yet available")
		return
	}

	m.redirectToPresignedURL(w, r, artifact.Location)
}

func (m *Module) handlePrepareArtifactsArchive(w http.ResponseWriter, r *http.Request) {
	if m.presignedURLProvider == nil {
		http.Error(w, "object storage not configured", http.StatusServiceUnavailable)
		return
	}
	if m.resultsStore == nil {
		http.Error(w, "results store not configured", http.StatusServiceUnavailable)
		return
	}

	summaryID, err := strconv.ParseInt(r.PathValue("summaryID"), 10, 64)
	if err != nil || summaryID <= 0 {
		http.Error(w, "invalid summary ID", http.StatusBadRequest)
		return
	}

	resultID, runLevel, err := parseArchiveQueryParams(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	artifactsMap, err := m.resultsStore.GetArtifactsForSummaries(r.Context(), []int64{summaryID})
	if err != nil {
		m.logger.Error("failed to get artifacts for archive", "error", err, "summary_id", summaryID)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	artifacts, ok := artifactsMap[summaryID]
	if !ok {
		http.Error(w, "summary not found", http.StatusNotFound)
		return
	}
	included, skipped := filterArtifactsForArchive(artifacts, resultID, runLevel)

	tmp, err := os.CreateTemp("", "screentest-archive-*.zip")
	if err != nil {
		m.logger.Error("failed to create temp archive file", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	success := false
	defer func() {
		if !success {
			cleanupTempFile(tmp)
		}
	}()
	archiveCtx, cancel := context.WithTimeout(r.Context(), artifactArchiveFetchTimeout)
	defer cancel()
	if err := m.writeArtifactsArchive(archiveCtx, tmp, included, skipped); err != nil {
		m.logger.Error("failed to build artifact archive", "error", err, "summary_id", summaryID)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if err := tmp.Close(); err != nil {
		m.logger.Error("failed to close temp archive file", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	success = true
	filename := archiveFilename(summaryID, resultID, runLevel)
	archiveID := uuid.New().String()
	m.archiveCache.Store(archiveID, archiveCacheEntry{
		path:     tmp.Name(),
		filename: filename,
		created:  time.Now(),
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(struct {
		ID string `json:"id"`
	}{ID: archiveID})
}

func (m *Module) handleDownloadArtifactsArchive(w http.ResponseWriter, r *http.Request) {
	archiveID := r.PathValue("archiveID")
	val, ok := m.archiveCache.Load(archiveID)
	if !ok {
		htmlutil.WriteNotFound(w, r, "archive not found or expired")
		return
	}
	entry := val.(archiveCacheEntry)
	f, err := os.Open(entry.path)
	if err != nil {
		m.logger.Error("failed to open archive file", "error", err, "archive_id", archiveID)
		htmlutil.WriteInternalServerError(w, r, "Failed to open archive file")
		return
	}
	defer f.Close()
	disposition := mime.FormatMediaType("attachment", map[string]string{"filename": entry.filename})
	if disposition == "" {
		disposition = `attachment; filename="screentest-artifacts.zip"`
	}
	w.Header().Set("Content-Disposition", disposition)
	w.Header().Set("Cache-Control", "private, no-store")
	http.ServeContent(w, r, entry.filename, entry.created, f)
}

func (m *Module) startArchiveCleanup(ctx context.Context) {
	go func() {
		t := time.NewTicker(archiveCacheCleanupInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				m.archiveCache.Range(func(k, v any) bool {
					entry := v.(archiveCacheEntry)
					if time.Since(entry.created) > archiveCacheTTL {
						m.archiveCache.Delete(k)
						if err := os.Remove(entry.path); err != nil && !os.IsNotExist(err) {
							m.logger.Warn("failed to remove expired archive", "error", err, "path", entry.path)
						}
					}
					return true
				})
			}
		}
	}()
}

func parseArchiveQueryParams(r *http.Request) (*int64, bool, error) {
	q := r.URL.Query()
	resultIDParam := q.Get("resultID")
	runLevel := q.Get("runLevel") == "1"
	if resultIDParam != "" && runLevel {
		return nil, false, errors.New("resultID and runLevel are mutually exclusive")
	}
	if resultIDParam == "" {
		return nil, runLevel, nil
	}
	resultID, err := strconv.ParseInt(resultIDParam, 10, 64)
	if err != nil || resultID <= 0 {
		return nil, false, errors.New("invalid result ID")
	}
	return &resultID, false, nil
}

func filterArtifactsForArchive(artifacts []*results.ScreentestRunArtifact, resultID *int64, runLevel bool) ([]*results.ScreentestRunArtifact, []skippedArchiveArtifact) {
	included := make([]*results.ScreentestRunArtifact, 0, len(artifacts))
	skipped := []skippedArchiveArtifact{}
	for _, a := range artifacts {
		if resultID != nil {
			if a.ResultID != nil && *a.ResultID == *resultID {
				included, skipped = addArtifactToArchiveSelection(included, skipped, a)
			}
			continue
		}
		if runLevel {
			if a.ResultID == nil {
				included, skipped = addArtifactToArchiveSelection(included, skipped, a)
			}
			continue
		}
		included, skipped = addArtifactToArchiveSelection(included, skipped, a)
	}
	return included, skipped
}

func addArtifactToArchiveSelection(included []*results.ScreentestRunArtifact, skipped []skippedArchiveArtifact, a *results.ScreentestRunArtifact) ([]*results.ScreentestRunArtifact, []skippedArchiveArtifact) {
	if hasS3Location(a.Location) {
		return append(included, a), skipped
	}
	return included, append(skipped, skippedArchiveArtifact{
		Artifact: a,
		Reason:   "non_s3_location",
	})
}

func archiveFilename(summaryID int64, resultID *int64, runLevel bool) string {
	switch {
	case resultID != nil:
		return fmt.Sprintf("screentest-summary-%d-result-%d-artifacts.zip", summaryID, *resultID)
	case runLevel:
		return fmt.Sprintf("screentest-summary-%d-run-level-artifacts.zip", summaryID)
	default:
		return fmt.Sprintf("screentest-summary-%d-artifacts.zip", summaryID)
	}
}

func (m *Module) writeArtifactsArchive(ctx context.Context, w io.Writer, artifacts []*results.ScreentestRunArtifact, skipped []skippedArchiveArtifact) error {
	zw := zip.NewWriter(w)
	staged, fetchSkipped := m.stageArtifactsForArchive(ctx, artifacts)
	defer cleanupStagedArchiveArtifacts(staged)
	skipped = append(skipped, fetchSkipped...)
	included := make([]*results.ScreentestRunArtifact, 0, len(artifacts))
	for i := range staged {
		artifact := staged[i].Artifact
		tmp := staged[i].File
		name := archiveEntryName(artifact)
		entry, err := zw.Create(name)
		if err != nil {
			_ = cleanupTempFile(tmp)
			staged[i].File = nil
			_ = zw.Close()
			return fmt.Errorf("create archive entry %q: %w", name, err)
		}
		if _, err := io.Copy(entry, tmp); err != nil {
			_ = cleanupTempFile(tmp)
			staged[i].File = nil
			_ = zw.Close()
			return fmt.Errorf("write archive entry %q: %w", name, err)
		}
		if err := cleanupTempFile(tmp); err != nil {
			m.logger.Warn("failed to clean up staged archive artifact", "error", err, "artifact_id", artifact.ID)
		}
		staged[i].File = nil
		included = append(included, artifact)
	}
	if err := writeArchiveManifest(zw, included, skipped); err != nil {
		_ = zw.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("close archive: %w", err)
	}
	return nil
}

func (m *Module) stageArtifactsForArchive(ctx context.Context, artifacts []*results.ScreentestRunArtifact) ([]stagedArchiveArtifact, []skippedArchiveArtifact) {
	if len(artifacts) == 0 {
		return nil, nil
	}
	workers := min(artifactArchiveFetchConcurrency, len(artifacts))
	jobs := make(chan archiveFetchJob)
	resultsCh := make(chan archiveFetchResult, len(artifacts))
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				file, err := m.fetchRunArtifactToTemp(ctx, job.Artifact)
				resultsCh <- archiveFetchResult{
					Index:    job.Index,
					Artifact: job.Artifact,
					File:     file,
					Err:      err,
				}
			}
		}()
	}

	go func() {
		defer close(jobs)
		for i, artifact := range artifacts {
			select {
			case jobs <- archiveFetchJob{Index: i, Artifact: artifact}:
			case <-ctx.Done():
				resultsCh <- archiveFetchResult{
					Index:    i,
					Artifact: artifact,
					Err:      ctx.Err(),
				}
			}
		}
	}()
	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	resultsByIndex := make([]archiveFetchResult, len(artifacts))
	for result := range resultsCh {
		resultsByIndex[result.Index] = result
	}
	staged := make([]stagedArchiveArtifact, 0, len(artifacts))
	skipped := []skippedArchiveArtifact{}
	for _, result := range resultsByIndex {
		if result.Err != nil {
			skipped = append(skipped, skippedArchiveArtifact{
				Artifact: result.Artifact,
				Reason:   "fetch_failed",
			})
			continue
		}
		staged = append(staged, stagedArchiveArtifact{
			Artifact: result.Artifact,
			File:     result.File,
		})
	}
	return staged, skipped
}

func (m *Module) fetchRunArtifactToTemp(ctx context.Context, artifact *results.ScreentestRunArtifact) (*os.File, error) {
	resp, err := m.fetchRunArtifactByLocation(ctx, artifact.Location)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	tmp, err := os.CreateTemp("", "screentest-artifact-*")
	if err != nil {
		return nil, fmt.Errorf("create staged artifact file: %w", err)
	}
	success := false
	defer func() {
		if !success {
			cleanupTempFile(tmp)
		}
	}()
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		return nil, fmt.Errorf("stage artifact body: %w", err)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("rewind staged artifact file: %w", err)
	}
	success = true
	return tmp, nil
}

func cleanupStagedArchiveArtifacts(staged []stagedArchiveArtifact) {
	for _, artifact := range staged {
		if artifact.File != nil {
			_ = cleanupTempFile(artifact.File)
		}
	}
}

func cleanupTempFile(f *os.File) error {
	name := f.Name()
	closeErr := f.Close()
	removeErr := os.Remove(name)
	if closeErr != nil {
		return closeErr
	}
	return removeErr
}

type skippedArchiveArtifact struct {
	Artifact *results.ScreentestRunArtifact
	Reason   string
}

type archiveFetchJob struct {
	Index    int
	Artifact *results.ScreentestRunArtifact
}

type archiveFetchResult struct {
	Index    int
	Artifact *results.ScreentestRunArtifact
	File     *os.File
	Err      error
}

type stagedArchiveArtifact struct {
	Artifact *results.ScreentestRunArtifact
	File     *os.File
}

type archiveCacheEntry struct {
	path     string
	filename string
	created  time.Time
}

type artifactArchiveManifest struct {
	Included []artifactArchiveManifestEntry `json:"included"`
	Skipped  []artifactArchiveManifestEntry `json:"skipped"`
	Counts   artifactArchiveManifestCounts  `json:"counts"`
}

type artifactArchiveManifestCounts struct {
	Total    int `json:"total"`
	Included int `json:"included"`
	Skipped  int `json:"skipped"`
}

type artifactArchiveManifestEntry struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Type      string `json:"type,omitempty"`
	SummaryID int64  `json:"summary_id"`
	ResultID  *int64 `json:"result_id,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

func writeArchiveManifest(zw *zip.Writer, included []*results.ScreentestRunArtifact, skipped []skippedArchiveArtifact) error {
	manifest := artifactArchiveManifest{
		Included: make([]artifactArchiveManifestEntry, 0, len(included)),
		Skipped:  make([]artifactArchiveManifestEntry, 0, len(skipped)),
		Counts: artifactArchiveManifestCounts{
			Total:    len(included) + len(skipped),
			Included: len(included),
			Skipped:  len(skipped),
		},
	}
	for _, artifact := range included {
		manifest.Included = append(manifest.Included, archiveManifestEntryFor(artifact, ""))
	}
	for _, skippedArtifact := range skipped {
		manifest.Skipped = append(manifest.Skipped, archiveManifestEntryFor(skippedArtifact.Artifact, skippedArtifact.Reason))
	}
	entry, err := zw.Create("manifest.json")
	if err != nil {
		return fmt.Errorf("create archive manifest: %w", err)
	}
	encoder := json.NewEncoder(entry)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(manifest); err != nil {
		return fmt.Errorf("write archive manifest: %w", err)
	}
	return nil
}

func archiveManifestEntryFor(artifact *results.ScreentestRunArtifact, reason string) artifactArchiveManifestEntry {
	return artifactArchiveManifestEntry{
		ID:        artifact.ID,
		Name:      artifact.Name,
		Type:      artifact.Type,
		SummaryID: artifact.SummaryID,
		ResultID:  artifact.ResultID,
		Reason:    reason,
	}
}

func (m *Module) fetchRunArtifactByLocation(ctx context.Context, location string) (*http.Response, error) {
	presigned, err := m.presignReadURL(ctx, location, artifactViewPresignExpiry)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, presigned.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("build artifact fetch request: %w", err)
	}
	for k, vals := range presigned.SignedHeader {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	resp, err := m.artifactViewClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch artifact from object storage: %s", scrubFetchError(err))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, fmt.Errorf("unexpected storage status %d", resp.StatusCode)
	}
	return resp, nil
}

func archiveEntryName(artifact *results.ScreentestRunArtifact) string {
	name := fileutil.SafeFilename(artifact.Name)
	if name == "" {
		name = fmt.Sprintf("artifact-%d", artifact.ID)
	} else {
		name = fmt.Sprintf("%d-%s", artifact.ID, name)
	}
	dir := "run"
	if artifact.ResultID != nil {
		dir = fmt.Sprintf("result-%d", *artifact.ResultID)
	}
	return dir + "/" + name
}

const (
	artifactViewPresignExpiry       = 5 * time.Minute
	artifactArchiveFetchConcurrency = 8
	artifactArchiveFetchTimeout     = 5 * time.Minute
	archiveCacheTTL                 = 1 * time.Hour
	archiveCacheCleanupInterval     = 15 * time.Minute
)

// Anything not in the allowlist falls back to text/plain so an attacker-
// controlled .html or .svg artifact can't XSS the Remediation Orchestrator session domain.
func inlineContentTypeForName(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".json":
		return "application/json"
	case ".yaml", ".yml":
		return "application/yaml"
	case ".csv":
		return "text/csv; charset=utf-8"
	default:
		return "text/plain; charset=utf-8"
	}
}

// Strips the URL out of *url.Error so signed URLs don't leak into logs.
func scrubFetchError(err error) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Err != nil {
			return fmt.Sprintf("%s: %s", urlErr.Op, urlErr.Err.Error())
		}
		return urlErr.Op
	}
	return err.Error()
}

func (m *Module) handleRunArtifactView(w http.ResponseWriter, r *http.Request) {
	if m.presignedURLProvider == nil {
		htmlutil.WriteServiceUnavailable(w, r, "object storage not configured")
		return
	}
	if m.resultsStore == nil {
		htmlutil.WriteServiceUnavailable(w, r, "results store not configured")
		return
	}

	artifactID, err := strconv.ParseInt(r.PathValue("artifactID"), 10, 64)
	if err != nil || artifactID <= 0 {
		http.Error(w, "invalid artifact ID", http.StatusBadRequest)
		return
	}

	artifact, err := m.resultsStore.GetArtifactByID(r.Context(), artifactID)
	if errors.Is(err, results.ErrArtifactNotFound) {
		htmlutil.WriteNotFound(w, r, "artifact not found")
		return
	}
	if err != nil {
		m.logger.Error("failed to get artifact", "error", err, "artifact_id", artifactID)
		htmlutil.WriteInternalServerError(w, r, "Failed to get artifact")
		return
	}
	if !hasS3Location(artifact.Location) {
		htmlutil.WriteNotFound(w, r, "artifact not available")
		return
	}

	resp, err := m.fetchRunArtifactByLocation(r.Context(), artifact.Location)
	if err != nil {
		m.logger.Error("failed to fetch artifact from object storage", "error", err, "artifact_id", artifactID)
		http.Error(w, "failed to fetch artifact from storage", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	m.streamArtifact(w, resp, path.Base(artifact.Name), "inline")
}

// streamArtifact copies an upstream object-storage response to the client.
// dispositionType is "inline" (render in a new tab) or "attachment" (force a
// save). For inline, the CSP and nosniff headers keep an attacker-controlled
// artifact (e.g. .html, .svg) from executing against the Remediation Orchestrator session
// domain, and inlineContentTypeForName backstops the same risk by allowlisting
// the Content-Type. For attachment, the type is forced to application/octet-
// stream so the browser never renders it in-page.
func (m *Module) streamArtifact(w http.ResponseWriter, resp *http.Response, filename, dispositionType string) {
	disposition := mime.FormatMediaType(dispositionType, map[string]string{"filename": filename})
	if disposition == "" {
		// FormatMediaType returns "" for filenames with control chars; degrade safely.
		disposition = dispositionType + `; filename="artifact"`
	}
	contentType := inlineContentTypeForName(filename)
	if dispositionType == "attachment" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", disposition)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'")
	w.Header().Set("Cache-Control", "private, no-cache")
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	if _, err := io.Copy(w, resp.Body); err != nil {
		m.logger.Warn("error streaming artifact to client", "error", err, "filename", filename)
	}
}

// @Summary Get node health history
// @Description Returns node health history records with cursor-based pagination. Records with id > offsetId are returned, ordered by id ASC.
// @Tags screen-test
// @Produce json
// @Param offsetId query int false "Cursor: return records with id greater than this value" default(0)
// @Param limit query int false "Maximum number of records to return (1-1000)" default(1000)
// @Success 200 {object} map[string]any "data: array of NodeHealthHistory, next_offset_id: cursor for next page"
// @Failure 400 {string} string "Bad Request"
// @Failure 500 {string} string "Internal Server Error"
// @Router /api/v1/screen-test/node-health-history [get]
func (m *Module) apiNodeHealthHistory(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	offsetID := int64(0)
	if v := r.URL.Query().Get("offsetId"); v != "" {
		parsed, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			http.Error(w, fmt.Sprintf("invalid offsetId: %v", err), http.StatusBadRequest)
			return
		}
		if parsed < 0 {
			http.Error(w, "offsetId must be non-negative", http.StatusBadRequest)
			return
		}
		offsetID = parsed
	}

	limit := 1000
	if v := r.URL.Query().Get("limit"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			http.Error(w, fmt.Sprintf("invalid limit: %v", err), http.StatusBadRequest)
			return
		}
		if parsed <= 0 || parsed > 1000 {
			http.Error(w, "limit must be between 1 and 1000", http.StatusBadRequest)
			return
		}
		limit = parsed
	}

	records, err := m.resultsStore.GetNodeHealthHistory(ctx, offsetID, limit)
	if err != nil {
		m.logger.Error("failed to query node health history", "error", err)
		http.Error(w, "failed to query node health history", http.StatusInternalServerError)
		return
	}

	nextOffsetID := offsetID
	if len(records) > 0 {
		nextOffsetID = records[len(records)-1].ID
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results.NodeHealthHistoryResponse{
		Data:         records,
		NextOffsetID: nextOffsetID,
	})
}

func (m *Module) handleScreenTestNode(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterID")
	hostname := r.PathValue("hostname")
	if clusterID != "" {
		// if this is non-empty, we got here through the old path, redirect to the updated URL with no clusterID
		http.Redirect(w, r, fmt.Sprintf("/screen-test/node/%s", hostname), http.StatusMovedPermanently)
		return
	}
	m.logger.Info("handleScreenTestNode called",
		"url", r.URL.Path,
		"hostname", hostname)

	ctx := r.Context()

	// Get the node info
	node, err := m.nodeRegistryProvider.GetNodeByHostnameCtx(ctx, "", hostname)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			htmlutil.WriteNotFound(w, r, fmt.Sprintf("Node not found: %s", hostname))
			return
		}
		m.logger.ErrorContext(r.Context(), "failed to get node info", "error", err, "hostname", hostname)
		htmlutil.WriteInternalServerError(w, r, "Failed to get node info")
		return
	}

	eventsByDCN, err := history.GetHistoryEventsByDatacenterNodeIDs(ctx, m.pool, "", "", []string{node.DatacenterNodeID}, nil, 0, false, "", "")
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to get latest history event", "error", err, "hostname", node.Hostname)
		htmlutil.WriteInternalServerError(w, r, "Failed to get latest history event")
		return
	}

	var latestRunTime *time.Time
	var latestRunWorkflowID string
	var status *NodeStatus
	events := eventsByDCN[node.DatacenterNodeID]
	if len(events) == 0 {
		status = &StatusUnknown
	} else {
		latestEvent := events[0] // slice is sorted newest-first
		status = statusForHistoryEvent(latestEvent)
		if latestEvent.EventType == history.EventTypeRunning {
			run, rErr := m.temporalStore.GetIndexerRun(ctx, latestEvent.WorkflowID, latestEvent.RunID)
			if rErr != nil && !errors.Is(rErr, pgx.ErrNoRows) {
				m.logger.ErrorContext(r.Context(), "failed to check workflow run status", "error", rErr, "workflow_id", latestEvent.WorkflowID, "run_id", latestEvent.RunID)
				htmlutil.WriteInternalServerError(w, r, "Failed to check workflow run status")
				return
			}
			if run == nil || indexer.IsTerminalStatus(run.Status) {
				status = &StatusUnknown
			}
		}
		latestRunWorkflowID = latestEvent.WorkflowID
		run, rErr := GetScreenTestRun(ctx, m.pool, latestEvent.RunID)
		if rErr != nil && !errors.Is(rErr, pgx.ErrNoRows) {
			m.logger.ErrorContext(r.Context(), "failed to get screen test run", "error", rErr, "hostname", node.Hostname, "run_id", latestEvent.RunID)
			htmlutil.WriteInternalServerError(w, r, "Failed to get run time for node")
			return
		}
		if run != nil {
			latestRunTime = &run.CreatedAt
		}
	}

	// Get the full test result history for the node (no time restriction)
	totalResultCount := math.MaxInt
	testRows := make([]*results.TestRow, 0)
	page := 1
	for len(testRows) < totalResultCount {
		// TODO: figure out how to disambiguate tests by cluster_id, since right now it's just a Hostname query
		resp, gtErr := m.resultsStore.GetTests(ctx, results.GetTestsOptions{
			HostnameFilter: node.Hostname,
			FromTime:       time.Unix(0, 0),
			PageSize:       200,
			Page:           page,
		})
		if gtErr != nil {
			m.logger.ErrorContext(r.Context(), "failed to get test results", "error", gtErr, "hostname", node.Hostname)
			htmlutil.WriteInternalServerError(w, r, "Failed to get test results")
			return
		}
		if totalResultCount == math.MaxInt {
			totalResultCount = resp.TotalCount
		}
		testRows = append(testRows, resp.Rows...)
		page++
	}

	testRowProvider := &TestRowProvider{
		rows: testRows,
	}

	// compute max string lengths to set column widths
	maxLenTestType := 4
	maxLenTestName := 8
	maxLenParentWorkflow := 16
	for _, r := range testRows {
		maxLenTestType = max(maxLenTestType, len(r.TestType))
		maxLenTestName = max(maxLenTestName, len(r.TestName))
		if r.WorkflowID != nil {
			maxLenParentWorkflow = max(maxLenParentWorkflow, len(*r.WorkflowID))
		}
	}

	workflowHrefFormatter := func(row any) string {
		var props map[string]any
		var ok bool
		var workflowId string
		if props, ok = row.(map[string]any); !ok {
			return ""
		}
		if workflowId, ok = props["workflow_id"].(string); !ok {
			return ""
		}
		return fmt.Sprintf("/screen-test/status/%s", workflowId)
	}

	resultTable, err := htmlutil.NewTable(htmlutil.TableOptions{
		ID:                "screen-test-node-results-table",
		BasePath:          r.URL.Path, // Set BasePath to current request path
		HidePagination:    true,
		ExtraFilterParams: []string{"dedupe"},
		Columns: []htmlutil.Column{
			{ID: "timestamp", Header: "Timestamp", Field: "timestamp", Width: htmlutil.TimestampColumnWidth},
			{ID: "parent_workflow", Header: "Parent Run", Field: "workflow_id", Href: workflowHrefFormatter, Width: fmt.Sprintf("%dch", maxLenParentWorkflow+2)},
			{ID: "test_type", Header: "Test Type", Field: "test_type", Filterable: true, Width: fmt.Sprintf("%dch", max(maxLenTestType, len("Test Type"))+8)},
			{ID: "test_name", Header: "Test Name", Field: "test_name", Filterable: true, Width: fmt.Sprintf("%dch", max(maxLenTestName, len("Test Name"))+8)},
			{ID: "status", Header: "Status", Field: "host_status", Width: "14ch"},
			{ID: "tags", Header: "Tags", Field: "tags"},
		},
		FieldFormatters: map[string]htmlutil.FieldFormatter{
			"timestamp": func(value any) template.HTML {
				var t time.Time
				t, _ = value.(time.Time) // don't panic if assertion fails, leave time at its zero value
				return htmlutil.RenderTime(t)
			},
			"host_status": func(value any) template.HTML {
				var nodeStatus string
				var ok bool
				if nodeStatus, ok = value.(string); !ok {
					nodeStatus = results.StatusUnknown
				}
				badgeStatus := badgeForNodeStatus(nodeStatus)
				caser := cases.Title(language.English)
				return template.HTML(fmt.Sprintf(`<nve-badge status="%s">%s</nve-badge>`, badgeStatus, caser.String(nodeStatus)))
			},
			"tags": func(value any) template.HTML {
				var tags []string
				tags, _ = value.([]string) // don't panic on fail, default to empty slice

				var builder strings.Builder
				for _, tag := range tags {
					// html.WriteString(fmt.Sprintf(`<MaestroTag>%s</MaestroTag>`, tag))
					fmt.Fprintf(&builder, `<nve-tag>%s</nve-tag>`, html.EscapeString(tag))
				}
				return template.HTML(builder.String())
			},
		},
	}, testRowProvider)
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to create test results table", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to create test results table")
		return
	}

	pageRenderer := func(tableHTML template.HTML, r *http.Request) ([]byte, error) {
		dedupeIsChecked := r.URL.Query().Get("dedupe") == "true"
		return htmlutil.RenderTemplateBytes(r.Context(), templateFS, "templates/screen_test_node.html", htmlutil.MapPage{
			"Title":               node.Hostname,
			"Node":                node,
			"Status":              status,
			"LatestRunTime":       latestRunTime,
			"LatestRunWorkflowID": latestRunWorkflowID,
			"ResultCount":         len(testRows),
			"ResultsTable":        tableHTML,
			"DedupeIsChecked":     dedupeIsChecked,
		})
	}
	resultTable.CreateHandler(pageRenderer)(w, r)
}

// requestWithoutInfiniteScrollBookmark strips cursor and row_offset so a full document GET
// always renders page 1 of the table
func requestWithoutInfiniteScrollBookmark(r *http.Request) *http.Request {
	q := r.URL.Query()
	q.Del("cursor")
	q.Del("row_offset")
	u := *r.URL
	u.RawQuery = q.Encode()
	out := r.Clone(r.Context())
	out.URL = &u
	return out
}

func (m *Module) handleSingleNodeTestReport(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		http.Error(w, "workflowID is required", http.StatusBadRequest)
		return
	}
	hostname := r.PathValue("hostname")
	if hostname == "" {
		http.Error(w, "hostname is required", http.StatusBadRequest)
		return
	}

	if r.URL.Query().Get("format") == "csv" {
		m.exportSingleNodeCSV(w, r, workflowID, hostname)
		return
	}

	isFragment := r.Header.Get("HX-Request") == "true" || r.URL.Query().Get("append") == "1"
	// Row offset for "#" column: only append/HTMX carry row_offset; full page always starts at 0.
	if isFragment {
		if rowOffset, err := strconv.Atoi(r.URL.Query().Get("row_offset")); err == nil && rowOffset >= 0 {
			r = r.WithContext(withSingleNodeRowOffset(r.Context(), rowOffset))
		}
	}

	// Fragment requests: HTMX (in-place swap) or infinite-scroll append (fetch). Both need table.ServeHTTP so append=1 returns only new rows + sentinel, not full table.
	// HTMX full table swaps get HX-Push-Url from htmlutil (filter/sort in address bar); append=1 exits early there without pushing.
	if isFragment {
		table, err := m.createSingleNodeTestDetailsTable(workflowID, hostname)
		if err != nil {
			m.logger.ErrorContext(r.Context(), "failed to create single node test details table", "error", err, "workflow_id", workflowID, "hostname", hostname)
			htmlutil.WriteInternalServerError(w, r, "failed to create single node test details table")
			return
		}
		table.ServeHTTP(w, r)
		return
	}

	// Full page load: render a full page with layout so styles and scripts apply.
	tableHTML, err := m.renderSingleNodeTestDetailsTableHTML(requestWithoutInfiniteScrollBookmark(r), workflowID, hostname)
	if err != nil {
		m.logger.ErrorContext(r.Context(), "failed to render single node test report", "error", err, "workflow_id", workflowID, "hostname", hostname)
		htmlutil.WriteInternalServerError(w, r, "failed to render single node test report")
		return
	}
	data := htmlutil.MapPage{
		"Title":      "Single Node Test Report",
		"WorkflowID": workflowID,
		"Hostname":   hostname,
		"TableHTML":  tableHTML,
		"TableID":    SafeTableID(workflowID, hostname),
	}
	htmlutil.RenderTemplateWithFuncs(r.Context(), templateFS, "templates/screen_test_report_single_node.html", w, data, nil)
}

func (m *Module) handleTestMetricsReport(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		http.Error(w, "workflowID is required", http.StatusBadRequest)
		return
	}

	testName := r.PathValue("testName")
	if testName == "" {
		http.Error(w, "testName is required", http.StatusBadRequest)
		return
	}

	testType := r.PathValue("testType")
	if !results.IsValidTestType(testType) {
		http.Error(w, "invalid test type", http.StatusBadRequest)
		return
	} else if testType == results.TestTypeSNST {
		http.Error(w, "SNST test type is not supported for metrics report", http.StatusBadRequest)
		return
	}

	args := metricsTableArgs{
		WorkflowID: workflowID,
		TestType:   testType,
		TestName:   testName,
	}

	if r.Header.Get("HX-Request") == "true" {
		table, _, err := m.metricsTableFromRequest(r, &args)
		if err != nil {
			m.logger.Error("failed to create metrics table", "error", err, "workflow_id", workflowID, "test_type", testType, "test_name", testName)
			htmlutil.WriteInternalServerError(w, r, "failed to create metrics table")
			return
		}
		table.ServeHTTP(w, r)
		return
	}

	pageResult, err := m.renderMetricsPage(r, args)
	if err != nil {
		m.logger.Error("failed to render metrics page", "error", err, "workflow_id", workflowID, "test_type", testType, "test_name", testName)
		htmlutil.WriteInternalServerError(w, r, "failed to render metrics page")
		return
	}

	title := fmt.Sprintf("%s Test Report", testType)

	data := htmlutil.MapPage{
		"Title":                title,
		"WorkflowID":           workflowID,
		"TestName":             testName,
		"TestType":             testType,
		"TableHTML":            pageResult.TableHTML,
		"ThroughputMatrixJSON": pageResult.ThroughputMatrixJSON,
		"ShowThroughputMatrix": pageResult.ShowThroughputMatrix,
	}
	htmlutil.RenderTemplateWithFuncs(r.Context(), templateFS, "templates/screen_test_report_metrics.html", w, data, nil)
}

type TestRowProvider struct {
	rows []*results.TestRow
}

func (p *TestRowProvider) GetData(ctx context.Context, req htmlutil.TableRequest) (htmlutil.TableData, error) {
	rows := make([]any, 0, len(p.rows))

	dedupe := strings.EqualFold(req.Filters["dedupe"], "true")
	var seen map[string]bool
	if dedupe {
		seen = make(map[string]bool)
	}
	computeKey := func(r *results.TestRow) string {
		return r.TestType + "\x00" + r.TestName
	}

	for _, r := range p.rows {
		if dedupe {
			// if this filter is set, we want only the latest occurrance of each test
			key := computeKey(r)
			if seen[key] {
				continue
			}
			seen[key] = true
		}
		if filterVal, exists := req.Filters["test_type"]; exists {
			if !strings.Contains(r.TestType, filterVal) {
				continue
			}
		}
		if filterVal, exists := req.Filters["test_name"]; exists {
			if !strings.Contains(r.TestName, filterVal) {
				continue
			}
		}
		var workflowID string
		if r.WorkflowID != nil {
			workflowID = *r.WorkflowID
		}
		rows = append(rows, map[string]any{
			"timestamp":   r.TestTimestamp,
			"workflow_id": workflowID,
			"test_type":   r.TestType,
			"test_name":   r.TestName,
			"host_status": r.HostStatus,
			"tags":        r.Tags,
		})
	}
	return htmlutil.TableData{
		Rows:          rows,
		TotalItems:    len(rows),
		NextPageToken: "",
	}, nil
}

func badgeForNodeStatus(status string) string {
	switch status {
	case results.StatusPassed:
		return "success"
	case results.StatusFailed:
		return "failed"
	case results.StatusSkipped:
		return "ignored"
	case results.StatusErrored:
		return "warning"
	case results.StatusUnknown:
		return "unknown"
	case results.StatusCancelled:
		return "stopping"
	default:
		return "unknown"
	}
}

func (m *Module) buildPhaseDataForScreenTestRun(
	runID string,
	phases []ScreenTestPhaseRun,
	uiPhases *[]statusHandlerUIPhase,
	nodeResults map[string]tracker.NodeResult,
	permanentlyFailedMap map[string]bool,
) error {
	for _, phase := range phases {
		var phaseState tracker.Phase
		if err := json.Unmarshal(phase.PhaseState, &phaseState); err != nil {
			m.logger.Error("failed to unmarshal phase state", "error", err, "run_id", runID, "phase_number", phase.PhaseNumber)
			return err
		}

		uiPhase := statusHandlerUIPhase{
			Number:     phase.PhaseNumber,
			Name:       phase.PhaseName,
			IsComplete: phase.Status == ScreenTestRunStatusCompleted,
			Groups:     make([]statusHandlerUIGroup, 0, len(phaseState.Groups)),
		}

		// Add timing information if available
		if phase.StartedAt != nil {
			uiPhase.StartTime = *phase.StartedAt
			uiPhase.HasTiming = true
		}
		if phase.CompletedAt != nil {
			uiPhase.EndTime = *phase.CompletedAt
			uiPhase.HasTiming = true
		}
		uiPhase.Status = strings.ToLower(string(phase.Status))
		if !uiPhase.StartTime.IsZero() && !uiPhase.EndTime.IsZero() {
			uiPhase.Duration = htmlutil.FormatDuration(uiPhase.EndTime.Sub(uiPhase.StartTime))
		}
		if uiPhase.Status == "running" && !uiPhase.StartTime.IsZero() {
			uiPhase.ElapsedTime = htmlutil.FormatDuration(time.Since(uiPhase.StartTime))
		}

		for _, group := range phaseState.Groups {
			uiGroup := statusHandlerUIGroup{
				ID:       group.ID,
				Type:     group.Type.String(),
				Status:   group.Status.String(),
				Error:    group.Error,
				Nodes:    group.Nodes,
				Size:     len(group.Nodes),
				NodeList: slurmutil.ConvertToNodeListSyntax(group.Nodes),
			}
			uiPhase.Groups = append(uiPhase.Groups, uiGroup)
		}

		*uiPhases = append(*uiPhases, uiPhase)

		for node, nodeResult := range phaseState.NodeResults {
			nodeResults[node] = nodeResult
			if nodeResult.PermanentFailureReason != "" {
				permanentlyFailedMap[node] = true
			}
		}
	}

	// Show the most recent phase first
	slices.Reverse(*uiPhases)
	return nil
}

func (m *Module) parseFailSummariesAndConvergedList(
	screenTestRun *ScreenTestRun,
	isCompleted bool,
	permanentlyFailedMap map[string]bool,
	uiPhases *[]statusHandlerUIPhase,
	permanentFailures *[]FailSummary,
	unconvergedNodes *[]string,
	processedResultGroups *[]ResultGroup,
) error {
	// FailSummaries can be nil for RUNNING runs
	var reasonNodeGroups []tracker.ReasonNodeGroup
	if screenTestRun != nil && screenTestRun.FailSummaries != nil {
		if err := json.Unmarshal(screenTestRun.FailSummaries, &reasonNodeGroups); err != nil {
			m.logger.Error("failed to unmarshal fail summaries", "error", err, "run_id", screenTestRun.RunID)
			return err
		}
	}

	// Convert to FailSummary structs
	for _, group := range reasonNodeGroups {
		*permanentFailures = append(*permanentFailures, FailSummary{
			Reason:    group.Reason,
			Nodes:     group.Nodes,
			NodeRange: slurmutil.ConvertToNodeListSyntax(group.Nodes),
		})
	}

	// ConvergedList can be nil for RUNNING runs
	var convergedList []SimpleNodeGroup
	if screenTestRun != nil && screenTestRun.ConvergedList != nil {
		if err := json.Unmarshal(screenTestRun.ConvergedList, &convergedList); err != nil {
			m.logger.Error("failed to unmarshal converged list", "error", err, "run_id", screenTestRun.RunID)
			return err
		}
	}

	if isCompleted {
		// Get all nodes that were in the test
		allNodesMap := make(map[string]bool)
		for _, phase := range *uiPhases {
			for _, group := range phase.Groups {
				for _, node := range group.Nodes {
					allNodesMap[node] = true
				}
			}
		}

		// Get nodes that are in converged groups
		convergedNodesMap := make(map[string]bool)
		for _, group := range convergedList {
			for _, node := range group.Nodes {
				convergedNodesMap[node] = true
			}
		}

		// Find nodes that are neither converged nor permanently failed
		// This includes nodes from failed groups in the final configuration
		for node := range allNodesMap {
			if !convergedNodesMap[node] && !permanentlyFailedMap[node] {
				*unconvergedNodes = append(*unconvergedNodes, node)
			}
		}

		sort.Strings(*unconvergedNodes)

		m.logger.Debug("Unconverged nodes calculation",
			"total_nodes", len(allNodesMap),
			"converged_nodes", len(convergedNodesMap),
			"permanently_failed", len(permanentlyFailedMap),
			"unconverged", len(*unconvergedNodes),
			"is_completed", isCompleted,
		)
	}

	// Process converged groups to add NodeList field
	for _, cg := range convergedList {
		*processedResultGroups = append(*processedResultGroups, ResultGroup{
			Nodes:    cg.Nodes,
			NodeList: slurmutil.ConvertToNodeListSyntax(cg.Nodes),
		})
	}
	return nil
}
