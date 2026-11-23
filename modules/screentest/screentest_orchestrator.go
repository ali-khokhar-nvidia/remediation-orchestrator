// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

const DefaultMaxParallelTests = 50

// workflow versioning changeIDs
const (
	screentest_orchestration_workflow_version = "screentest_workflow_orchestration_version" // overall orchestrator workflow version
	screentest_phase_runner_workflow_version  = "screentest_phase_runner_workflow_version"  // overall phase workflow version
	screentest_dispatch_run_analysis_v3       = "screentest_dispatch_run_analysis_v3"       // dispatch run-level analysis (v3 orchestrator)
)

// dispatchRunAnalysisAndLog starts run-level analysis for a non-canceled orchestration.
// A dispatch failure is logged, never returned — it must not fail run completion.
func (m *Module) dispatchRunAnalysisAndLog(ctx workflow.Context, workflowID, runID string) {
	if _, err := m.dispatchRunAnalysisFn(ctx, dispatchRunAnalysisArgs{OrchestrationWorkflowID: workflowID}).Get(ctx); err != nil {
		workflow.GetLogger(ctx).Warn("failed to dispatch run analysis workflows", "run_id", runID, "error", err)
	}
}

// toJSONOrNil marshals v to JSON for a jsonb column. Returns nil on error or when
// v marshals to the JSON null literal; UpdateScreentestRun treats nil as a no-op for that field.
func toJSONOrNil(ctx workflow.Context, field string, v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		workflow.GetLogger(ctx).Warn("failed to marshal checkpoint field", "field", field, "error", err)
		return nil
	}
	if string(data) == "null" {
		return nil
	}
	return data
}

func failedNodeCount(groups []tracker.ReasonNodeGroup) int {
	n := 0
	for _, g := range groups {
		n += len(g.Nodes)
	}
	return n
}

func buildCheckpointScreentestRunArgs(ctx workflow.Context, runID string, status *ScreenTestRunStatus, trk *tracker.Tracker) checkpointScreentestRunArgs {
	failGroups := trk.GetFailureReasonGroups()
	failSummariesJSON := toJSONOrNil(ctx, "fail_summaries", failGroups)
	totalNodes := trk.GetNodeCount()
	failedCount := failedNodeCount(failGroups)
	phaseCount := len(trk.GetPhases())
	return checkpointScreentestRunArgs{
		RunID:           runID,
		Status:          status,
		PhaseCount:      &phaseCount,
		NodeCount:       &totalNodes,
		FailSummaries:   failSummariesJSON,
		FailedNodeCount: &failedCount,
	}
}

func (m *Module) checkpointPhaseRunEnd(ctx workflow.Context, phaseID int64, phase *tracker.Phase, status ScreenTestRunStatus) {
	if phaseID == 0 {
		return
	}
	completedAt := workflow.Now(ctx)
	phaseStateJSON := toJSONOrNil(ctx, "phase_state", phase)
	if _, cpErr := m.checkpointPhaseRunUpdateFn(ctx, checkpointPhaseRunUpdateArgs{
		PhaseID:     phaseID,
		Status:      status,
		CompletedAt: completedAt,
		PhaseState:  phaseStateJSON,
	}).Get(ctx); cpErr != nil {
		workflow.GetLogger(ctx).Warn("failed to checkpoint phase run", "status", status, "error", cpErr)
	}
}

// Metric status constants for consistent status labels across all metrics
const (
	metricStatusCompleted = "completed"
	metricStatusFailed    = "failed"
	metricStatusCancelled = "cancelled"
)

// PhaseTimingInfo contains timing information for a phase
type PhaseTimingInfo struct {
	PhaseNumber int           `json:"phase_number"`
	StartTime   time.Time     `json:"start_time"`
	EndTime     time.Time     `json:"end_time"`
	Duration    time.Duration `json:"duration"`
	Status      string        `json:"status"`
}

// SimpleNodeGroup is a simplified version of tracker.NodeGroup for JSON serialization
// that excludes circular references (Parents/Children fields)
type SimpleNodeGroup struct {
	ID            string    `json:"id"`
	Nodes         []string  `json:"nodes"`
	Type          string    `json:"type"`
	Status        string    `json:"status"`
	Error         string    `json:"error"`
	CreatedAt     time.Time `json:"created_at"`
	CompletedAt   time.Time `json:"completed_at"`
	MergeAttempts int       `json:"merge_attempts"`
}

// NodeLockMode controls how the orchestrator acquires per-node locks for a run.
type NodeLockMode string

const (
	// NodeLockAllOrNothing acquires locks on all candidate nodes and fails if any
	// is already locked by another workflow. This is the default; the empty value
	// (e.g. an in-flight run deserialized after this field was added) maps to it.
	NodeLockAllOrNothing NodeLockMode = "all_or_nothing"
	// NodeLockBestEffort acquires locks on whatever nodes are free, drops
	// already-locked nodes, and proceeds with the subset.
	NodeLockBestEffort NodeLockMode = "best_effort"
	// NodeLockNone skips locking entirely; all candidate nodes proceed unfiltered.
	NodeLockNone NodeLockMode = "none"
)

// orDefault resolves the zero value to the historical default so callers and
// replayed workflows treat an unset mode as all_or_nothing.
func (m NodeLockMode) orDefault() NodeLockMode {
	if m == "" {
		return NodeLockAllOrNothing
	}
	return m
}

// validate rejects unrecognized modes at ingestion so a typo (e.g. "non")
// cannot silently fall through the orchestrator switch's default arm and
// acquire locks when the caller intended NodeLockNone. The empty string is
// accepted and resolves to the default via orDefault.
func (m NodeLockMode) validate() error {
	switch m {
	case "", NodeLockAllOrNothing, NodeLockBestEffort, NodeLockNone:
		return nil
	}
	return fmt.Errorf("invalid node_lock_mode %q: must be one of %q, %q, %q", m, NodeLockAllOrNothing, NodeLockBestEffort, NodeLockNone)
}

func (o ScreenTestOptions) effectiveNodeLockMode() NodeLockMode {
	return o.NodeLockMode.orDefault()
}

// ScreenTestOptions contains options for ScreenTest orchestration
type ScreenTestOptions struct {
	// Node selection
	NodeSelection *NodeSelectionConfig `json:"node_selection"` // How to select nodes to test

	// Test execution
	MaxParallelTests int `json:"max_parallel_tests"` // Maximum concurrent validations

	// Grouping and phases
	FixedPhaseConfigs []FixedPhaseConfig `json:"fixed_phase_configs"`
	SieveConfig       *SieveConfig       `json:"sieve_config"`

	// Workflow configuration
	EntrypointName string         `json:"entrypoint_name"`     // Name of the validation entrypoint
	ScriptName     string         `json:"script_name"`         // Name of the script containing the workflows
	ScriptID       *uuid.UUID     `json:"script_id,omitempty"` // Pins to specific script version
	LaunchArgs     map[string]any `json:"launch_args"`         // Launch arguments to pass to the entrypoint workflow
	NodeLockMode   NodeLockMode   `json:"node_lock_mode"`      // How the orchestrator acquires per-node locks; empty == all_or_nothing

	Tags        []string `json:"tags"`         // Tags to associate with the run
	RequestedBy string   `json:"requested_by"` // User who requested the run
}

// NodeSelectionConfig defines how to select nodes for testing
type NodeSelectionConfig struct {
	// SLURM-based selection
	SlurmReservation string   `json:"slurm_reservation"` // Optional SLURM reservation filter
	NodeStates       []string `json:"node_states"`       // Filter by node states (e.g., idle, allocated)

	// Node list/pattern selection (mutually exclusive options)
	ExplicitNodes []string `json:"explicit_nodes"` // Explicit list of node names

	// Regex-based filtering (applied after other filters)
	HostnameRegex   string   `json:"hostname_regex"`    // Regex to match hostnames
	RegexGroupIndex int      `json:"regex_group_index"` // Which capture group contains the grouping key (1-based)
	TargetGroups    []string `json:"target_groups"`     // Which groups to include (e.g., rack IDs)

	// NodeRegistry-based selection (mutually exclusive with Slurm reservation path)
	Categories []string `json:"categories"` // Select nodes by noderegistry category (OR logic)

	// DataHall is a selection mode of its own: every node currently claimed
	// into this data hall's break-fix VPC (DSX), hostnames resolved from the
	// node registry by serial. It is mutually exclusive with every other mode.
	DataHall string `json:"data_hall"`
}

// needsSlurm reports whether the selection carries slurm-only filters
// (reservation or state), which routes candidate fetching through slurm.
func (n *NodeSelectionConfig) needsSlurm() bool {
	return n.SlurmReservation != "" || len(n.NodeStates) > 0
}

// hasSelectionMode reports whether at least one selection mode is present.
// hostname_regex is a filter over a mode's result, not a mode itself, and
// there is no fetch-all default, so a mode-less selection selects nothing.
func (n *NodeSelectionConfig) hasSelectionMode() bool {
	return n.needsSlurm() || len(n.Categories) > 0 || len(n.ExplicitNodes) > 0 || n.DataHall != ""
}

// Validate rejects mode-less selections and selections that combine
// categories with slurm-only filters: categories resolve through the node
// registry, so the two cannot be composed. explicit_nodes can combine with
// either side (intersection). The Starlark node_selection_config constructor
// calls this, so scripts fail at construction rather than at start.
// Deployment-dependent rules (whether claim scoping applies) live in
// Module.validateNodeSelection; this covers only self-contained ones.
func (n *NodeSelectionConfig) Validate() error {
	if !n.hasSelectionMode() {
		return fmt.Errorf("no node selection specified; provide explicit_nodes, categories, data_hall, slurm_reservation, or node_states")
	}
	if n.needsSlurm() && len(n.Categories) > 0 {
		return fmt.Errorf("categories are mutually exclusive with slurm_reservation and node_states: reservation and state filtering require slurm, categories resolve through the node registry")
	}
	if n.DataHall != "" && (n.needsSlurm() || len(n.Categories) > 0 || len(n.ExplicitNodes) > 0) {
		return fmt.Errorf("data_hall is a selection mode of its own (every node claimed into the hall) and cannot be combined with explicit_nodes, categories, slurm_reservation, or node_states")
	}
	return nil
}

// claimScoped reports whether node selection is scoped to NICo-claimed
// nodes. It is an explicit config opt-in rather than nico-module presence,
// because a tenant can load nico for break-fix alone and still screen
// through slurm; NewModule rejects the flag without the nico module.
func (m *Module) claimScoped() bool {
	return m.claimScopedSelectionEnabled && m.nicoProvider != nil
}

// availableDataHalls returns the REST-capable halls screening may select,
// or nil on deployments without a claimed-node source.
func (m *Module) availableDataHalls() []string {
	if !m.claimScoped() {
		return nil
	}
	contexts := m.nicoProvider.DataHallContexts()
	names := make([]string, 0, len(contexts))
	for _, dh := range contexts {
		if dh.RESTEnabled {
			names = append(names, dh.Name)
		}
	}
	return names
}

// validateNodeSelection layers the deployment-dependent rules over
// NodeSelectionConfig.Validate: the data-hall mode and claim scoping exist
// exactly when this deployment has a claimed-node source (the nico module) —
// a config cannot know that on its own. Every "is this selection allowed on
// this deployment" rule lives here so the fetchers just fetch.
func (m *Module) validateNodeSelection(n *NodeSelectionConfig) error {
	if err := n.Validate(); err != nil {
		return err
	}
	// Slurm candidates never intersect the claimed set, so on a claim-scoped
	// (DSX) deployment that path must not run at all.
	if n.needsSlurm() && m.claimScoped() {
		return fmt.Errorf("slurm_reservation and node_states cannot be used on this deployment: node selection is scoped to claimed nodes, which slurm does not track")
	}
	if n.DataHall == "" {
		return nil
	}
	if !m.claimScoped() {
		return fmt.Errorf("data_hall %q was set but this deployment is not claim-scoped (claim_scoped_selection_enabled plus the nico module); remove data_hall from the node selection", n.DataHall)
	}
	// Reject unsupported halls here so an arbitrary POSTed or scripted value gets
	// a clear selection error instead of a not-found failure layers deeper.
	halls := m.availableDataHalls()
	if !slices.Contains(halls, n.DataHall) {
		return fmt.Errorf("data_hall %q is not a configured data hall with REST enabled (available: %s)", n.DataHall, strings.Join(halls, ", "))
	}
	return nil
}

func (n *NodeSelectionConfig) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"slurm_reservation": scriptrt.MakeStarValue("the SLURM reservation to use", n.SlurmReservation),
		"node_states":       scriptrt.MakeStarValue("the node states to use", n.NodeStates),
		"explicit_nodes":    scriptrt.MakeStarValue("the explicit nodes to use", n.ExplicitNodes),
		"hostname_regex":    scriptrt.MakeStarValue("the hostname regex to use", n.HostnameRegex),
		"regex_group_index": scriptrt.MakeStarValue("the regex group index to use", n.RegexGroupIndex),
		"target_groups":     scriptrt.MakeStarValue("the target groups to use", n.TargetGroups),
		"categories":        scriptrt.MakeStarValue("noderegistry categories to select nodes from (OR logic)", n.Categories),
		"data_hall":         scriptrt.MakeStarValue("data hall whose claimed break-fix VPC nodes are selected", n.DataHall),
	}
}

type SieveConfig struct {
	SieveEnabled     bool `json:"sieve_enabled"`
	MinimumGroupSize int  `json:"minimum_group_size"` // Minimum nodes per test group
	MaxNodeAttempts  int  `json:"max_node_attempts"`  // Maximum times a node can fail before being permanently excluded (default: 8)
}

func (s *SieveConfig) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"sieve_enabled":      scriptrt.MakeStarValue("the sieve enabled to use", s.SieveEnabled),
		"minimum_group_size": scriptrt.MakeStarValue("the minimum group size to use", s.MinimumGroupSize),
		"max_node_attempts":  scriptrt.MakeStarValue("the max node attempts to use", s.MaxNodeAttempts),
	}
}

type FixedPhaseConfig struct {
	PhaseName     string         `json:"name"`
	PhaseType     string         `json:"phase_type"`
	PhaseSettings map[string]any `json:"phase_settings"`
}

func (f *FixedPhaseConfig) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":           scriptrt.MakeStarValue("the name of the phase", f.PhaseName),
		"phase_type":     scriptrt.MakeStarValue("the type of the phase", f.PhaseType),
		"phase_settings": scriptrt.MakeStarValue("the settings of the phase", f.PhaseSettings),
	}
}

var (
	fixedPhaseTypeRandom        = "fpt_random"
	fixedPhaseTypeRegex         = "regex"
	fixedPhaseTypeIndividual    = "individual"
	fixedPhaseTypeSingle        = "single"
	fixedPhaseTypeSlurmTopology = "slurm_topology"
)

var validGroupingStrategyKeys = map[string]struct{}{
	fixedPhaseTypeRandom:        {},
	fixedPhaseTypeRegex:         {},
	fixedPhaseTypeIndividual:    {},
	fixedPhaseTypeSingle:        {},
	fixedPhaseTypeSlurmTopology: {},
}

// normalizeScreenTestPhaseName maps phase types to standardized phase names for metrics.
// This ensures consistent metric emission regardless of user-provided phase names.
// For SNST/MNST tests, this function returns the normalized phase name (SNST/MNST)
// based on the phase type, making dashboard queries reliable and complete.
func normalizeScreenTestPhaseName(phaseType, phaseName string) string {
	switch phaseType {
	case fixedPhaseTypeIndividual:
		return "SNST" // Single Node Screen Test
	case fixedPhaseTypeSlurmTopology:
		return "MNST" // Multi Node Screen Test
	default:
		// For other phase types (single, fpt_random, regex, etc.),
		// keep the original phase name as-is
		return phaseName
	}
}

// eventTypeToMetricStatus converts history.EventType to metric status strings.
// This ensures consistency between event types and metric status values.
func eventTypeToMetricStatus(eventType history.EventType) string {
	switch eventType {
	case history.EventTypePassed:
		return metricStatusCompleted
	case history.EventTypeFailed:
		return metricStatusFailed
	case history.EventTypeCanceled:
		return metricStatusCancelled
	default:
		// For unknown event types, return lowercase string representation
		return strings.ToLower(string(eventType))
	}
}

// ScreenTestOrchestrationResult is the workflow result. Empty by design — the
// orchestrator's outputs (run summary, per-phase results) are persisted via
// activities, not the workflow's return payload. Returning a pointer-to-struct
// here exists to satisfy the dynamic loader's workflow-shape contract (see
// moduleloader/capturing_worker.go) so screentest can be loaded per-tenant.
type ScreenTestOrchestrationResult struct{}

// ScreenTestOrchestrationWorkflow routes each run to the orchestrator implementation
// for its recorded version. GetVersion pins the supported version range, so a history
// whose version falls outside it fails fast on replay rather than running mismatched
// logic.
func (m *Module) ScreenTestOrchestrationWorkflow(ctx workflow.Context, options ScreenTestOptions) (*ScreenTestOrchestrationResult, error) {
	version := workflow.GetVersion(ctx, screentest_orchestration_workflow_version, 3, 3)

	var err error
	switch version {
	case workflow.DefaultVersion:
		err = errors.New("the default version of the screentest orchestration workflow is no longer supported")
	case 3:
		err = ScreenTestOrchestrationWorkflow_v3(ctx, m, options)
	default:
		err = fmt.Errorf("unsupported screentest orchestrator workflow version: %v", version)
	}

	// Record which orchestrator version ran this orchestration. Guarded by !IsReplaying so it
	// fires once, on the leading edge as the run finishes; remains the drain signal for the
	// next version transition.
	if !workflow.IsReplaying(ctx) && m.metrics != nil {
		m.metrics.recordOrchestrationVersion(orchestrationVersionLabel(version))
	}

	if err != nil {
		return nil, err
	}
	return &ScreenTestOrchestrationResult{}, nil
}

// orchestrationVersionLabel renders a workflow version as a metric label, mapping the
// sentinel DefaultVersion to "default" so dashboards read default/1/2/3.
func orchestrationVersionLabel(v workflow.Version) string {
	if v == workflow.DefaultVersion {
		return "default"
	}
	return strconv.Itoa(int(v))
}

// computeGroupingStrategies parses FixedPhaseConfig entries into GroupingStrategy instances
func (m *Module) computeGroupingStrategies(ctx workflow.Context, configs []FixedPhaseConfig, minGroupSize int) ([]tracker.GroupingStrategy, error) {
	var computedFixedPhases []tracker.GroupingStrategy

	var topo *topology.Topology

	for _, fpc := range configs {
		switch fpc.PhaseType {
		case fixedPhaseTypeRandom:
			// Parse random grouping settings
			groupSize := minGroupSize // default to minimum group size
			allowUneven := false

			if size, ok := fpc.PhaseSettings["group_size"].(float64); ok {
				groupSize = int(size)
			}
			if uneven, ok := fpc.PhaseSettings["allow_uneven"].(bool); ok {
				allowUneven = uneven
			}

			computedFixedPhases = append(computedFixedPhases, &tracker.RandomGroupingStrategy{
				RNG:         temporalutil.NewTemporalRandomNumberGenerator(ctx),
				GroupSize:   groupSize,
				AllowUneven: allowUneven,
			})

		case fixedPhaseTypeRegex:
			// Parse regex grouping settings
			pattern := ""
			groupIndex := 1 // default to first capture group

			if p, ok := fpc.PhaseSettings["pattern"].(string); ok {
				pattern = p
			}
			if idx, ok := fpc.PhaseSettings["group_index"].(float64); ok {
				groupIndex = int(idx)
			}

			if pattern != "" {
				computedFixedPhases = append(computedFixedPhases, &tracker.RegexGroupingStrategy{
					Pattern:    pattern,
					GroupIndex: groupIndex,
				})
			}

		case fixedPhaseTypeIndividual:
			// Individual node grouping (one group per node)
			computedFixedPhases = append(computedFixedPhases, &tracker.IndividualGroupingStrategy{})

		case fixedPhaseTypeSingle:
			// Single group containing all nodes
			computedFixedPhases = append(computedFixedPhases, tracker.SingleGroupStrategy())

		case fixedPhaseTypeSlurmTopology:
			// Slurm topology grouping
			if topo == nil {
				// lazily load the topology, so that we don't block the workflow
				// waiting for an uneeded topology, but we also don't need to load it more than once.
				topologyResult, err := m.getTopologyFn(ctx, getTopologyArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get slurm topology: %w", err)
				}
				topo = topologyResult.Topology
			}
			computedFixedPhases = append(computedFixedPhases, &tracker.SlurmTopologyGroupingStrategy{
				Topology: topo,
			})

		default:
			// Unknown phase type - log warning but continue
			workflow.GetLogger(ctx).Warn("Unknown fixed phase type", "type", fpc.PhaseType)
		}
	}

	if len(computedFixedPhases) == 0 {
		// If no valid fixed phases were configured, use a default single group strategy
		computedFixedPhases = append(computedFixedPhases, tracker.SingleGroupStrategy())
	}

	return computedFixedPhases, nil
}

// PhaseRunInput is the input for a phase runner child workflow
type PhaseRunInput struct {
	ScreenTestRunID string `json:",omitempty"`
	Tracker         *tracker.Phase
	Groups          []*tracker.NodeGroup
	Options         ScreenTestOptions
	Logger          *slog.Logger
	OrchestrationID int64
	PhaseNum        int
	PhaseName       string
	ClusterID       string
}

type PhaseRunResult struct {
	Results             map[string]GroupResults    `json:"results"`
	DispatchPublication *dispatchResultPublication `json:"dispatch_publication,omitempty"`
}

type ValidatorResult struct {
	Result         bool              `json:"result"`
	FailureReason  string            `json:"failure_reason"`
	FailedTest     string            `json:"failed_test"`
	ReproCmd       string            `json:"repro_cmd"`
	LogPath        string            `json:"log_path"`
	KnownBadNodes  map[string]string `json:"known_bad_nodes"`
	SkippedNodes   map[string]string `json:"skipped_nodes"`
	NonFatalErrors []string          `json:"non_fatal_errors"`
	// Workers open the reference so result-document bytes stay out of workflow payloads.
	ResultRecord *scriptrt.File `json:"result_record,omitempty"`
}

type GroupResults struct {
	Canceled        bool                          `json:"canceled"`
	Error           string                        `json:"error"`
	GroupID         string                        `json:"group_id"`
	NodeResults     map[string]tracker.NodeResult `json:"node_results"`
	ValidatorResult *ValidatorResult              `json:"validator_result"`
	WorkflowID      string                        `json:"workflow_id,omitempty"`
	RunID           string                        `json:"run_id,omitempty"`
}

// computePhaseWorkflowId builds the tenant-scoped workflow ID for a phase runner child
// workflow. The base ID is kept within Temporal's length limit (truncating the script
// identifier, then hashing, when the inputs are long), and the canonical tenant.ScopedID
// prefix is applied outside that base so even long IDs stay attributable and parseable in
// Temporal UI, logs, and tooling. An empty tenant identity (default tenant, or a legacy run
// before the caller's version gate) returns the base unchanged, keeping existing IDs and
// replays stable. A tenant ID with no UUID still scopes (tenant.ScopedID uses the ID),
// so partial propagation cannot silently reintroduce a cross-tenant collision.
func computePhaseWorkflowId(input *PhaseRunInput, nodeGroup *tracker.NodeGroup, tenantID, tenantUUID string) string {
	maxIdLen := MaxWorkflowIDLength
	scriptIdent := fmt.Sprintf("%s-%s", input.Options.ScriptName, input.Options.EntrypointName)
	phaseName := strings.ReplaceAll(input.PhaseName, " ", "_")

	// hashedBase collapses the identifying inputs to a fixed-length base when they are too
	// long. It never includes the tenant; the tenant is applied outside via tenant.ScopedID.
	hashedBase := func() string {
		h := sha256.New()
		fmt.Fprintf(h, "%s-%s", input.Options.ScriptName, input.Options.EntrypointName)
		h.Write([]byte(nodeGroup.ID))
		fmt.Fprintf(h, "%d", input.PhaseNum)
		h.Write([]byte(phaseName))
		return fmt.Sprintf("screentest-validation-%x", h.Sum(nil))
	}

	base := fmt.Sprintf("screentest-validation-%s-%s-phase-%d-%s", scriptIdent, nodeGroup.ID, input.PhaseNum, phaseName)
	if len(base) > maxIdLen {
		diff := len(base) - maxIdLen
		if diff < len(scriptIdent) {
			// Make the base shorter by truncating the script identifier.
			scriptIdent = scriptIdent[:len(scriptIdent)-diff]
			base = fmt.Sprintf("screentest-validation-%s-%s-phase-%d-%s", scriptIdent, nodeGroup.ID, input.PhaseNum, phaseName)
		} else {
			base = hashedBase()
			if len(base) > maxIdLen {
				base = base[:maxIdLen]
			}
		}
	}

	// Apply the tenant prefix outside the (possibly hashed) base.
	workflowID := tenant.ScopedID(tenantID, tenantUUID, base)
	if len(workflowID) > maxIdLen {
		// Prefixing pushed it over: hash the base so the prefix stays outside and visible.
		workflowID = tenant.ScopedID(tenantID, tenantUUID, hashedBase())
		if len(workflowID) > maxIdLen {
			workflowID = workflowID[:maxIdLen]
		}
	}
	return workflowID
}

// computePhaseRunnerWorkflowID derives the phase-runner child workflow ID from the
// already tenant-scoped orchestration workflow ID plus the phase number. When the
// parent ID and the -phase-N suffix fit, the readable form is kept for debuggability.
// When they would exceed the length limit, a digest of the FULL parent ID is folded
// into a bounded readable prefix (<prefix>-<digest>-phase-N): truncating the parent's
// tail alone could map two distinct parents to the same phase ID, whereas the
// full-name digest preserves collision resistance while shortening aggressively. The
// suffix is always kept, since it distinguishes phases of the same orchestration.
// Deterministic; the caller version-gates it and picks maxLen so in-flight
// orchestrations keep the pre-change ID on replay.
func computePhaseRunnerWorkflowID(parentID string, phaseNum, maxLen int) string {
	suffix := fmt.Sprintf("-phase-%d", phaseNum)
	if len(parentID)+len(suffix) <= maxLen {
		return parentID + suffix
	}
	sum := sha256.Sum256([]byte(parentID))
	digest := fmt.Sprintf("%x", sum[:])[:16] // 64 bits of the full-parent digest
	prefixBudget := maxLen - len(suffix) - len(digest) - 1
	return runeBoundaryPrefix(parentID, prefixBudget) + "-" + digest + suffix
}

// computeNodeStatuses returns a map of node -> status based on validator result and phase error.
// statuses: node_passed | node_failed | node_unknown | node_skipped
func computeNodeStatuses(nodes []string, validatorResult *ValidatorResult, phaseError string, canceled bool) map[string]history.EventType {
	statuses := make(map[string]history.EventType, len(nodes))

	// Gather known bad nodes deterministically
	badNodes := map[string]string{}
	if validatorResult != nil && validatorResult.KnownBadNodes != nil {
		for n, reason := range wfutil.Iterate(validatorResult.KnownBadNodes) {
			badNodes[n] = reason
		}
	}

	if canceled {
		// if the run was canceled, but we already had detected some bad nodes prior to
		// the run being canceled, let's mark all bad nodes as failed and everything else as unknown.
		for _, n := range nodes {
			if _, isBad := badNodes[n]; isBad {
				statuses[n] = history.EventTypeFailed
			} else {
				statuses[n] = history.EventTypeUnknown
			}
		}
		return statuses
	}

	success := validatorResult != nil && validatorResult.Result && phaseError == ""
	if success {
		for _, n := range nodes {
			if _, isBad := badNodes[n]; isBad {
				statuses[n] = history.EventTypeFailed
			} else {
				statuses[n] = history.EventTypePassed
			}
		}
		return statuses
	}

	// Not success
	skippedNodes := map[string]string{}
	if validatorResult != nil && validatorResult.SkippedNodes != nil {
		for n, reason := range wfutil.Iterate(validatorResult.SkippedNodes) {
			skippedNodes[n] = reason
		}
	}

	for _, n := range nodes {
		_, isBad := badNodes[n]
		_, isSkipped := skippedNodes[n]
		if isSkipped {
			statuses[n] = history.EventTypeSkipped
		} else if isBad {
			statuses[n] = history.EventTypeFailed
		} else {
			statuses[n] = history.EventTypeUnknown
		}
	}
	return statuses
}

// PhaseRunnerWorkflow runs all validations for a phase as a child workflow.
// Returns *PhaseRunResult to satisfy the dynamic loader's workflow-shape
// contract; Temporal serializes the pointer and the value identically, so
// callers using .Get(ctx, &phaseResult) are unaffected.
func (m *Module) PhaseRunnerWorkflow(ctx workflow.Context, input PhaseRunInput) (*PhaseRunResult, error) {
	version := workflow.GetVersion(ctx, screentest_phase_runner_workflow_version, 1, 1)
	switch version {
	case 1:
		res, err := PhaseRunnerWorkflow_v1(ctx, m, input)
		if err != nil {
			return nil, err
		}
		return &res, nil
	default:
		return nil, fmt.Errorf("unsupported phase runner workflow version: %v", version)
	}
}

// getValidationEntrypoint retrieves the validation workflow entrypoint with optional script ID
func (m *Module) getValidationEntrypoint(ctx workflow.Context, entrypointName string, scriptName string, scriptID *uuid.UUID) (*scriptrt.Entrypoint, error) {
	if scriptID != nil {
		entrypoints, err := m.wfOps.GetEntrypointsByScriptID(ctx, *scriptID, ScreenTestEntrypoint)
		if err != nil {
			return nil, fmt.Errorf("failed to get entrypoints: %w", err)
		}
		for _, entrypoint := range entrypoints {
			if entrypoint.Name() == entrypointName && entrypoint.ScriptName() == scriptName {
				return entrypoint, nil
			}
		}
		return nil, fmt.Errorf("validation workflow not found: %s (script ID: %s; the script may have been archived mid-run)", entrypointName, scriptID.String())
	}

	entrypoint, err := m.wfOps.GetEntrypoint(ctx, ScreenTestEntrypoint, scriptName, entrypointName)
	if err != nil {
		return nil, fmt.Errorf("validation workflow not found: %s: %w", entrypointName, err)
	}
	return entrypoint, nil
}

// unwrapChildWorkflowError extracts the actual workflow error from Temporal's ChildWorkflowExecutionError
func unwrapChildWorkflowError(err error) string {
	if err == nil {
		return ""
	}

	// Try to unwrap ChildWorkflowExecutionError to get the underlying cause
	var childWorkflowErr *temporal.ChildWorkflowExecutionError
	if errors.As(err, &childWorkflowErr) {
		// Get the underlying cause of the child workflow failure
		cause := childWorkflowErr.Unwrap()
		if cause != nil {
			// Check for specific Temporal error types
			var appErr *temporal.ApplicationError
			if errors.As(cause, &appErr) {
				// Application error - return the error message and type
				if appErr.Type() != "" {
					return fmt.Sprintf("%s (%s)", appErr.Error(), appErr.Type())
				}
				return appErr.Error()
			}

			var timeoutErr *temporal.TimeoutError
			if errors.As(cause, &timeoutErr) {
				return fmt.Sprintf("timeout: %s", timeoutErr.Error())
			}

			var canceledErr *temporal.CanceledError
			if errors.As(cause, &canceledErr) {
				return fmt.Sprintf("canceled: %s", canceledErr.Error())
			}

			var panicErr *temporal.PanicError
			if errors.As(cause, &panicErr) {
				return fmt.Sprintf("panic: %s", panicErr.Error())
			}

			// Other types of errors
			return cause.Error()
		}
		// Fallback to child workflow error message if no cause
		return childWorkflowErr.Error()
	}

	// Check if this is directly one of the Temporal error types (not wrapped in ChildWorkflowExecutionError)
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		if appErr.Type() != "" {
			return fmt.Sprintf("%s (%s)", appErr.Error(), appErr.Type())
		}
		return appErr.Error()
	}

	var timeoutErr *temporal.TimeoutError
	if errors.As(err, &timeoutErr) {
		return fmt.Sprintf("timeout: %s", timeoutErr.Error())
	}

	var canceledErr *temporal.CanceledError
	if errors.As(err, &canceledErr) {
		return fmt.Sprintf("canceled: %s", canceledErr.Error())
	}

	var panicErr *temporal.PanicError
	if errors.As(err, &panicErr) {
		return fmt.Sprintf("panic: %s", panicErr.Error())
	}

	// Not a recognized Temporal error, return as-is
	return err.Error()
}

// convertNodeGroupsToSimple converts tracker.NodeGroup slice to SimpleNodeGroup slice
// to avoid circular reference issues during JSON encoding
func convertNodeGroupsToSimple(groups []*tracker.NodeGroup) []*SimpleNodeGroup {
	simple := make([]*SimpleNodeGroup, 0, len(groups))
	for _, g := range groups {
		if g == nil {
			continue
		}
		simple = append(simple, &SimpleNodeGroup{
			ID:            g.ID,
			Nodes:         g.Nodes,
			Type:          g.Type.String(),
			Status:        g.Status.String(),
			Error:         g.Error,
			CreatedAt:     g.CreatedAt,
			CompletedAt:   g.CompletedAt,
			MergeAttempts: g.MergeAttempts,
		})
	}
	return simple
}

// createInitialHistoryEventsForNodeGroup creates the initial history events for a node group before the script workflow is launched.
func createInitialHistoryEventsForNodeGroup(input *PhaseRunInput, group *tracker.NodeGroup) []history.RecordEventArgs {
	var events []history.RecordEventArgs
	// Create one event per node in the group
	for _, node := range group.Nodes {
		nodeCopy := node // capture loop variable
		event := history.RecordEventArgs{
			OrchestrationID: input.OrchestrationID,
			PhaseNumber:     &input.PhaseNum,
			PhaseName:       &input.PhaseName,
			GroupID:         &group.ID,
			Hostname:        &nodeCopy,
			TestKind:        input.Options.EntrypointName,
			EventType:       history.EventTypeRunning,
			Tags: map[string]string{
				"node_count": fmt.Sprintf("%d", len(group.Nodes)),
			},
		}
		events = append(events, event)
	}
	return events
}

// createFinalHistoryEventsForNodeGroup creates the final history events for a node group after the script workflow is completed.
func createFinalHistoryEventsForNodeGroup(input *PhaseRunInput, group *tracker.NodeGroup, res GroupResults) []history.RecordEventArgs {
	gID := group.ID
	validatorResult := res.ValidatorResult

	// Compute the node statuses based on the validator result and the group result.
	nodeStatuses := computeNodeStatuses(group.Nodes, validatorResult, res.Error, res.Canceled)

	var events []history.RecordEventArgs
	for _, node := range group.Nodes {
		n := node // capture loop variable
		nodeEventType := nodeStatuses[n]

		tags := map[string]string{
			"error":      res.Error,
			"node_count": fmt.Sprintf("%d", len(group.Nodes)),
		}
		if validatorResult != nil {
			if reason, ok := validatorResult.KnownBadNodes[n]; ok && reason != "" {
				tags["reason"] = reason
			}
		}

		event := history.RecordEventArgs{
			OrchestrationID: input.OrchestrationID,
			PhaseNumber:     &input.PhaseNum,
			PhaseName:       &input.PhaseName,
			GroupID:         &gID,
			Hostname:        &n,
			TestKind:        input.Options.EntrypointName,
			EventType:       nodeEventType,
			Tags:            tags,
		}
		events = append(events, event)
	}
	return events
}
