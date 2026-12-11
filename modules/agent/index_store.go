// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/pgxutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// AgentIndexerVersion is bumped when indexing data shape changes.
const AgentIndexerVersion = 1

// AgentRunRow represents a persisted agent run.
type AgentRunRow struct {
	Model              *string         `db:"model"`
	TokensInput        *int64          `db:"tokens_input"`
	TokensOutput       *int64          `db:"tokens_output"`
	ID                 int64           `db:"id"`
	WorkflowID         string          `db:"workflow_id"`
	RunID              string          `db:"run_id"`
	ParentWorkflowID   *string         `db:"parent_workflow_id"`
	ParentRunID        *string         `db:"parent_run_id"`
	ParentHost         *string         `db:"parent_host"`
	AgentLabel         string          `db:"agent_label"`
	InitialPrompt      string          `db:"initial_prompt"`
	Choices            json.RawMessage `db:"choices"`
	Tools              json.RawMessage `db:"tools"`
	DebugMetadata      json.RawMessage `db:"debug_metadata" json:"debug_metadata,omitempty"`
	TimeoutSeconds     *int64          `db:"timeout_seconds"`
	MaxIterations      *int            `db:"max_iterations"`
	RequireApproval    *bool           `db:"require_approval"`
	Status             string          `db:"status"`
	CurrentIteration   int             `db:"current_iteration"`
	WaitingForApproval bool            `db:"waiting_for_approval"`
	LastError          *string         `db:"last_error"`
	StartedAt          time.Time       `db:"started_at"`
	CompletedAt        *time.Time      `db:"completed_at"`
	LastActivityAt     *time.Time      `db:"last_activity_at"`
	ElapsedSeconds     *int64          `db:"elapsed_seconds"`
	FinalChoice        *string         `db:"final_choice"`
	FinalDescription   *string         `db:"final_description"`
	TotalErrors        *int            `db:"total_errors"`
	IndexedByVersion   int             `db:"indexed_by_version"`
	CreatedAt          time.Time       `db:"created_at"`
	UpdatedAt          time.Time       `db:"updated_at"`
}

// AgentMessageRow represents a single message in the conversation.
type AgentMessageRow struct {
	ID         int64     `db:"id"`
	AgentRunID int64     `db:"agent_run_id"`
	SequenceID int       `db:"sequence_id"`
	Iteration  int       `db:"iteration"`
	Role       string    `db:"role"`
	Content    string    `db:"content"`
	CreatedAt  time.Time `db:"created_at"`
}

// AgentToolCallRow represents a tool invocation for analytics.
type AgentToolCallRow struct {
	ID         int64     `db:"id"`
	AgentRunID int64     `db:"agent_run_id"`
	SequenceID int       `db:"sequence_id"`
	Iteration  int       `db:"iteration"`
	ToolName   string    `db:"tool_name"`
	ToolInput  *string   `db:"tool_input"`
	ToolOutput *string   `db:"tool_output"`
	Error      *string   `db:"error"`
	DurationMs *int      `db:"duration_ms"`
	CreatedAt  time.Time `db:"created_at"`
}

type IterationSummary struct {
	CreatedAt  time.Time `json:"created_at"`
	DurationMs int       `json:"duration_ms"`
	ToolName   string    `json:"tool_name"`
	ToolOutput *string   `json:"tool_output,omitempty"`
	Error      *string   `json:"error,omitempty"`
	Iteration  int       `json:"iteration"`
	Thinking   *string   `json:"thinking,omitempty"`
}

// Shared by every read that scans AgentRunRow; a field added without a column here fails all of them.
const agentRunSelectColumns = `id, workflow_id, run_id, parent_workflow_id, parent_run_id, parent_host, agent_label,
       initial_prompt, choices, tools, debug_metadata, timeout_seconds, max_iterations, require_approval,
       status, current_iteration, waiting_for_approval, last_error,
       started_at, completed_at, last_activity_at, elapsed_seconds,
       final_choice, final_description, total_errors, model, tokens_input, tokens_output,
       indexed_by_version, created_at, updated_at`

// AgentIndexStore handles persistence for self-indexed agent workflows.
type AgentIndexStore struct {
	pool *pgxpool.Pool
}

func NewAgentIndexStore(pool *pgxpool.Pool) *AgentIndexStore {
	return &AgentIndexStore{pool: pool}
}

// Pool returns the underlying database pool for direct queries.
func (s *AgentIndexStore) Pool() *pgxpool.Pool {
	return s.pool
}

// InsertRun creates a new agent run record.
func (s *AgentIndexStore) InsertRun(ctx context.Context, rec AgentRunRow) error {
	if s.pool == nil {
		return fmt.Errorf("agent index store not configured")
	}

	query := `
INSERT INTO agent_runs (
    tenant_uuid, workflow_id, run_id, parent_workflow_id, parent_run_id, parent_host, agent_label,
    initial_prompt, choices, tools, debug_metadata, timeout_seconds, max_iterations, require_approval,
    status, current_iteration, waiting_for_approval,
    started_at, indexed_by_version, created_at, updated_at
) VALUES (
    @tenant_uuid, @workflow_id, @run_id, @parent_workflow_id, @parent_run_id, @parent_host, @agent_label,
    @initial_prompt, @choices, @tools, @debug_metadata, @timeout_seconds, @max_iterations, @require_approval,
    @status, @current_iteration, @waiting_for_approval,
    @started_at, @indexed_by_version, NOW(), NOW()
) ON CONFLICT (tenant_uuid, workflow_id, run_id) DO UPDATE
SET parent_host = EXCLUDED.parent_host,
    updated_at = NOW()
WHERE agent_runs.parent_host IS NULL AND EXCLUDED.parent_host IS NOT NULL`

	args := pgx.NamedArgs{
		"tenant_uuid":          tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":          rec.WorkflowID,
		"run_id":               rec.RunID,
		"parent_workflow_id":   rec.ParentWorkflowID,
		"parent_run_id":        rec.ParentRunID,
		"parent_host":          rec.ParentHost,
		"agent_label":          rec.AgentLabel,
		"initial_prompt":       rec.InitialPrompt,
		"choices":              rec.Choices,
		"tools":                rec.Tools,
		"debug_metadata":       rec.DebugMetadata,
		"timeout_seconds":      rec.TimeoutSeconds,
		"max_iterations":       rec.MaxIterations,
		"require_approval":     rec.RequireApproval,
		"status":               rec.Status,
		"current_iteration":    rec.CurrentIteration,
		"waiting_for_approval": rec.WaitingForApproval,
		"started_at":           rec.StartedAt,
		"indexed_by_version":   rec.IndexedByVersion,
	}

	_, err := s.pool.Exec(ctx, query, args)
	return err
}

// UpdateRunState updates iteration state during execution.
func (s *AgentIndexStore) UpdateRunState(ctx context.Context, workflowID, runID string, iteration int, waitingForApproval bool, lastError *string) error {
	if s.pool == nil {
		return fmt.Errorf("agent index store not configured")
	}

	query := `
UPDATE agent_runs SET
    current_iteration = @iteration,
    waiting_for_approval = @waiting_for_approval,
    last_error = @last_error,
    last_activity_at = NOW(),
    updated_at = NOW()
WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id`

	args := pgx.NamedArgs{
		"tenant_uuid":          tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":          workflowID,
		"run_id":               runID,
		"iteration":            iteration,
		"waiting_for_approval": waitingForApproval,
		"last_error":           lastError,
	}

	_, err := s.pool.Exec(ctx, query, args)
	return err
}

// UpdateRunCompletion updates completion fields for an existing run.
func (s *AgentIndexStore) UpdateRunCompletion(ctx context.Context, workflowID, runID string, status string, completedAt time.Time, elapsedSeconds *int64, finalChoice, finalDescription *string, totalErrors *int, usage AgentRunUsage) error {
	if s.pool == nil {
		return fmt.Errorf("agent index store not configured")
	}

	query := `
UPDATE agent_runs SET
    status = @status,
    completed_at = @completed_at,
    last_activity_at = @completed_at,
    elapsed_seconds = @elapsed_seconds,
    final_choice = @final_choice,
    final_description = @final_description,
    total_errors = @total_errors,
    model = COALESCE(NULLIF(@model, ''), model),
    tokens_input = COALESCE(@tokens_input, tokens_input),
    tokens_output = COALESCE(@tokens_output, tokens_output),
    updated_at = NOW()
WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id`

	args := pgx.NamedArgs{
		"tenant_uuid":       tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":       workflowID,
		"run_id":            runID,
		"status":            status,
		"completed_at":      completedAt,
		"elapsed_seconds":   elapsedSeconds,
		"final_choice":      finalChoice,
		"final_description": finalDescription,
		"total_errors":      totalErrors,
		"model":             usage.Model,
		"tokens_input":      usage.TokensInput,
		"tokens_output":     usage.TokensOutput,
	}

	_, err := s.pool.Exec(ctx, query, args)
	return err
}

// ReflectionRow is one post-run reflection to persist for an agent run; more
// kinds can be added without a schema change.
type ReflectionRow struct {
	Kind    string          `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

// UpsertRunReflection writes one reflection, replacing any existing row of the
// same kind so a retried activity is idempotent.
func (s *AgentIndexStore) UpsertRunReflection(ctx context.Context, workflowID, runID, kind string, payload json.RawMessage) error {
	if s.pool == nil {
		return fmt.Errorf("agent index store not configured")
	}

	query := `
INSERT INTO agent_run_reflections (agent_run_id, kind, payload, created_at)
VALUES (
    (SELECT id FROM agent_runs WHERE workflow_id = @workflow_id AND run_id = @run_id),
    @kind, @payload, NOW()
) ON CONFLICT (agent_run_id, kind) DO UPDATE SET payload = EXCLUDED.payload, created_at = NOW()`

	_, err := s.pool.Exec(ctx, query, pgx.NamedArgs{
		"workflow_id": workflowID,
		"run_id":      runID,
		"kind":        kind,
		"payload":     payload,
	})
	return err
}

// GetRunReflections returns the post-run reflections for a run, keyed by kind.
func (s *AgentIndexStore) GetRunReflections(ctx context.Context, workflowID, runID string) (map[string]json.RawMessage, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}

	query := `
SELECT ref.kind, ref.payload
FROM agent_run_reflections ref
JOIN agent_runs r ON r.id = ref.agent_run_id
WHERE r.workflow_id = @workflow_id AND r.run_id = @run_id`

	rows, err := s.pool.Query(ctx, query, pgx.NamedArgs{"workflow_id": workflowID, "run_id": runID})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]json.RawMessage)
	for rows.Next() {
		var kind string
		var payload json.RawMessage
		if err := rows.Scan(&kind, &payload); err != nil {
			return nil, err
		}
		out[kind] = payload
	}
	return out, rows.Err()
}

// CorrectStatus updates a workflow's status if it doesn't match the expected terminal state.
func (s *AgentIndexStore) CorrectStatus(ctx context.Context, workflowID, runID, status, finalChoice string) error {
	if s.pool == nil {
		return nil
	}

	query := `
UPDATE agent_runs SET
    status = @status,
    final_choice = COALESCE(final_choice, @final_choice),
    completed_at = COALESCE(completed_at, NOW()),
    updated_at = NOW()
WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id AND status = 'RUNNING'`

	_, err := s.pool.Exec(ctx, query, pgx.NamedArgs{
		"tenant_uuid":  tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":  workflowID,
		"run_id":       runID,
		"status":       status,
		"final_choice": finalChoice,
	})
	return err
}

// StaleRun represents a workflow that may need status reconciliation.
type StaleRun struct {
	WorkflowID string
	RunID      string
}

// GetStaleRunningRuns returns workflows that are marked as RUNNING but started more than maxAge ago.
func (s *AgentIndexStore) GetStaleRunningRuns(ctx context.Context, maxAge time.Duration) ([]StaleRun, error) {
	if s.pool == nil {
		return nil, nil
	}

	query := `
SELECT workflow_id, run_id FROM agent_runs
WHERE tenant_uuid = @tenant_uuid AND status = 'RUNNING' AND started_at < @cutoff
ORDER BY started_at DESC
LIMIT 100`

	cutoff := time.Now().Add(-maxAge)
	rows, err := s.pool.Query(ctx, query, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"cutoff":      cutoff,
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var runs []StaleRun
	for rows.Next() {
		var r StaleRun
		if err := rows.Scan(&r.WorkflowID, &r.RunID); err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

// InsertMessage inserts a single message.
func (s *AgentIndexStore) InsertMessage(ctx context.Context, workflowID, runID string, sequenceID, iteration int, role, content string) error {
	if s.pool == nil {
		return fmt.Errorf("agent index store not configured")
	}

	query := `
INSERT INTO agent_messages (agent_run_id, sequence_id, iteration, role, content, created_at)
VALUES (
    (SELECT id FROM agent_runs WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id),
    @sequence_id, @iteration, @role, @content, NOW()
) ON CONFLICT (agent_run_id, sequence_id) DO NOTHING`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id": workflowID,
		"run_id":      runID,
		"sequence_id": sequenceID,
		"iteration":   iteration,
		"role":        role,
		"content":     content,
	}

	_, err := s.pool.Exec(ctx, query, args)
	return err
}

// InsertToolCall inserts a tool invocation record.
func (s *AgentIndexStore) InsertToolCall(ctx context.Context, workflowID, runID string, sequenceID, iteration int, toolName string, toolInput, toolOutput, toolError *string, durationMs *int) error {
	if s.pool == nil {
		return fmt.Errorf("agent index store not configured")
	}

	query := `
INSERT INTO agent_tool_calls (agent_run_id, sequence_id, iteration, tool_name, tool_input, tool_output, error, duration_ms, created_at)
VALUES (
    (SELECT id FROM agent_runs WHERE tenant_uuid = @tenant_uuid AND workflow_id = @workflow_id AND run_id = @run_id),
    @sequence_id, @iteration, @tool_name, @tool_input, @tool_output, @error, @duration_ms, NOW()
) ON CONFLICT (agent_run_id, sequence_id) DO NOTHING`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id": workflowID,
		"run_id":      runID,
		"sequence_id": sequenceID,
		"iteration":   iteration,
		"tool_name":   toolName,
		"tool_input":  toolInput,
		"tool_output": toolOutput,
		"error":       toolError,
		"duration_ms": durationMs,
	}

	_, err := s.pool.Exec(ctx, query, args)
	return err
}

// ListRunsOptions configures filtering and pagination for ListRuns.
type ListRunsOptions struct {
	Page             int
	PageSize         int
	WorkflowID       string
	AgentLabel       string
	Status           string
	ParentWorkflowID pgxutil.ColumnFilter
	// ParentHost filters the dedicated parent_host column populated at index
	// time from the parent workflow's "Hostname" Temporal search attribute.
	ParentHost  pgxutil.ColumnFilter
	FinalChoice string
	MaxAge      time.Duration // Filter to runs started within this duration (default: 30 days)
}

// AgentRunWithIterations bundles an AgentRunRow with summaries of the tool calls.
// Iteration details are tuncated, use GetRunWithMessages to get the full details.
type AgentRunWithIterations struct {
	AgentRunRow
	Iterations []IterationSummary
}

// agentRunWithIterationsRow is used internally for scanning query results.
type agentRunWithIterationsRow struct {
	AgentRunRow
	IterationsJSON []byte `db:"iterations_abbreviated"`
}

// ListRunsResult contains paginated agent runs.
type ListRunsResult struct {
	Runs       []AgentRunWithIterations
	TotalCount int
}

// ListRuns returns recent agent runs from the past month.
func (s *AgentIndexStore) ListRuns(ctx context.Context, limit int) ([]AgentRunWithIterations, error) {
	result, err := s.ListRunsWithPagination(ctx, ListRunsOptions{
		Page:     1,
		PageSize: limit,
		MaxAge:   30 * 24 * time.Hour, // 30 days
	})
	if err != nil {
		return nil, err
	}
	return result.Runs, nil
}

// ListRunsWithPagination returns agent runs with filtering and pagination support.
func (s *AgentIndexStore) ListRunsWithPagination(ctx context.Context, opts ListRunsOptions) (*ListRunsResult, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}

	if opts.PageSize <= 0 {
		opts.PageSize = 25
	}
	if opts.Page <= 0 {
		opts.Page = 1
	}
	offset := (opts.Page - 1) * opts.PageSize

	// Default to 30 days if no max age specified
	maxAge := opts.MaxAge
	if maxAge <= 0 {
		maxAge = 30 * 24 * time.Hour // 30 days
	}
	cutoffTime := time.Now().Add(-maxAge)

	// Build WHERE clause dynamically
	conditions := []string{"tenant_uuid = @tenant_uuid", "started_at >= @cutoff_time"}
	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"limit":       opts.PageSize,
		"offset":      offset,
		"cutoff_time": cutoffTime,
	}

	if opts.WorkflowID != "" {
		conditions = append(conditions, "workflow_id ~* @workflow_id")
		args["workflow_id"] = opts.WorkflowID
	}
	if opts.AgentLabel != "" {
		conditions = append(conditions, "agent_label ~* @agent_label")
		args["agent_label"] = opts.AgentLabel
	}
	if opts.Status != "" {
		conditions = append(conditions, "UPPER(status) = UPPER(@status)")
		args["status"] = opts.Status
	}
	if opts.ParentWorkflowID != nil {
		filterCond, filterArgs := opts.ParentWorkflowID.SQLCondition("parent_workflow_id", "parent_workflow_id_filter")
		conditions = append(conditions, filterCond)
		maps.Copy(args, filterArgs)
	}
	if opts.ParentHost != nil {
		filterCond, filterArgs := opts.ParentHost.SQLCondition("parent_host", "parent_host_filter")
		conditions = append(conditions, filterCond)
		maps.Copy(args, filterArgs)
	}
	if opts.FinalChoice != "" {
		conditions = append(conditions, "UPPER(final_choice) = UPPER(@final_choice)")
		args["final_choice"] = opts.FinalChoice
	}

	whereClause := "WHERE " + conditions[0]
	for i := 1; i < len(conditions); i++ {
		whereClause += " AND " + conditions[i]
	}

	// Count query
	countQuery := fmt.Sprintf(`SELECT COUNT(*) FROM agent_runs %s`, whereClause)
	var totalCount int
	err := s.pool.QueryRow(ctx, countQuery, args).Scan(&totalCount)
	if err != nil {
		return nil, fmt.Errorf("failed to count runs: %w", err)
	}

	// Data query
	dataQuery := fmt.Sprintf(`
SELECT %s,
       (SELECT
			jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
				'created_at',  assistant_msgs.created_at,
				'duration_ms', tc.duration_ms,
				'thinking',    assistant_msgs.content_trunc,
				'tool_name',   tc.tool_name,
				'tool_output', tc.tool_output_trunc,
				'error',       tc.error_trunc
		)) ORDER BY tc.iteration ASC)
		FROM (
			SELECT DISTINCT ON (iteration)
				iteration, tool_name, duration_ms,
				CASE WHEN LENGTH(tool_output) > 500 THEN LEFT(tool_output, 500) || '...' ELSE tool_output END as tool_output_trunc,
				CASE WHEN LENGTH(error) > 500 THEN LEFT(error, 500) || '...' ELSE error END as error_trunc
			FROM agent_tool_calls
			WHERE agent_run_id = r.id
			ORDER BY iteration DESC, created_at DESC, id
			LIMIT 50
		) tc
		JOIN (
			SELECT iteration, created_at,
				CASE WHEN LENGTH(content) > 500 THEN LEFT(content, 500) || '...' ELSE content END AS content_trunc
			FROM agent_messages
			WHERE agent_run_id = r.id AND role = 'assistant'
		) assistant_msgs ON assistant_msgs.iteration = tc.iteration
	) AS iterations_abbreviated
FROM agent_runs r
%s
ORDER BY r.started_at DESC
LIMIT @limit OFFSET @offset`, agentRunSelectColumns, whereClause)

	rows, err := s.pool.Query(ctx, dataQuery, args)
	if err != nil {
		return nil, err
	}
	scannedRows, err := pgx.CollectRows(rows, pgx.RowToStructByName[agentRunWithIterationsRow])
	if err != nil {
		return nil, fmt.Errorf("failed to scan rows: %w", err)
	}

	runs := make([]AgentRunWithIterations, 0, len(scannedRows))
	for _, row := range scannedRows {
		var iterations []IterationSummary
		if len(row.IterationsJSON) > 0 {
			if err := json.Unmarshal(row.IterationsJSON, &iterations); err != nil {
				return nil, fmt.Errorf("error decoding json for %s: %w", row.RunID, err)
			}
		}
		runs = append(runs, AgentRunWithIterations{
			AgentRunRow: row.AgentRunRow,
			Iterations:  iterations,
		})
	}

	return &ListRunsResult{
		Runs:       runs,
		TotalCount: totalCount,
	}, nil
}

// GetRunWithMessages returns a run and all its messages for UI rendering.
// If runID is empty, returns the latest run for the given workflowID.
func (s *AgentIndexStore) GetRunWithMessages(ctx context.Context, workflowID, runID string) (*AgentRunRow, []AgentMessageRow, error) {
	run, err := s.getRun(ctx, workflowID, runID)
	if err != nil {
		return nil, nil, err
	}

	messages, err := s.GetMessagesForRun(ctx, run.ID)
	if err != nil {
		return run, nil, err
	}

	return run, messages, nil
}

func (s *AgentIndexStore) getRun(ctx context.Context, workflowID, runID string) (*AgentRunRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}

	runQuery := fmt.Sprintf(`
SELECT %s
FROM agent_runs
WHERE tenant_uuid = @tenant_uuid
  AND workflow_id = @workflow_id`, agentRunSelectColumns)
	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id": workflowID,
	}

	if runID == "" {
		runQuery += `
ORDER BY started_at DESC
LIMIT 1`
	} else {
		runQuery += `
  AND run_id = @run_id`
		args["run_id"] = runID
	}

	rows, err := s.pool.Query(ctx, runQuery, args)
	if err != nil {
		return nil, err
	}

	run, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[AgentRunRow])
	if err != nil {
		return nil, err
	}
	return &run, nil
}

const (
	debugMetadataKeyFailureID = "failure_id"
	debugMetadataKeySummaryID = "summary_id"
)

var indexedDebugMetadataKeys = map[string]bool{
	debugMetadataKeyFailureID: true,
	debugMetadataKeySummaryID: true,
}

// GetRunsByFailureID returns the agent runs tagged with the given screentest
// failure id, oldest first.
func (s *AgentIndexStore) GetRunsByFailureID(ctx context.Context, failureID int64) ([]AgentRunRow, error) {
	return s.runsByDebugMetadata(ctx, debugMetadataKeyFailureID, failureID)
}

// GetRunsBySummaryID returns the agent runs tagged with the given screentest
// run summary id, oldest first.
func (s *AgentIndexStore) GetRunsBySummaryID(ctx context.Context, summaryID int64) ([]AgentRunRow, error) {
	return s.runsByDebugMetadata(ctx, debugMetadataKeySummaryID, summaryID)
}

// debugMetadataPredicate matches runs tagged with key and @id. Callers pass a
// literal, never caller input.
//
// The key is interpolated rather than bound because Postgres stops folding bound
// parameters to constants once a statement's plan goes generic, and a Param
// matches neither the expression index nor its partial predicate. The id is
// compared as text to mirror the index — casting to bigint here would mean
// casting in the index too, which fails the INSERT for any run whose arbitrary
// debug_metadata holds a non-integer under this key.
func debugMetadataPredicate(key string) string {
	return fmt.Sprintf(`(debug_metadata ? '%[1]s' AND debug_metadata->>'%[1]s' = @id)`, key)
}

func (s *AgentIndexStore) runsByDebugMetadata(ctx context.Context, key string, id int64) ([]AgentRunRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	if !indexedDebugMetadataKeys[key] {
		return nil, fmt.Errorf("no debug_metadata index for key %q", key)
	}

	query := fmt.Sprintf(`
SELECT %s
FROM agent_runs
WHERE tenant_uuid = @tenant_uuid
  AND %s
ORDER BY started_at ASC, id ASC`, agentRunSelectColumns, debugMetadataPredicate(key))

	rows, err := s.pool.Query(ctx, query, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"id":          strconv.FormatInt(id, 10),
	})
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[AgentRunRow])
}

// GetMessagesForRun returns every message for a run in sequence order.
//
// agent_messages carries no tenant of its own, so the join is what scopes it.
func (s *AgentIndexStore) GetMessagesForRun(ctx context.Context, agentRunID int64) ([]AgentMessageRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}

	query := `
SELECT m.id, m.agent_run_id, m.sequence_id, m.iteration, m.role, m.content, m.created_at
FROM agent_messages m
JOIN agent_runs r ON r.id = m.agent_run_id
WHERE m.agent_run_id = @agent_run_id
  AND r.tenant_uuid = @tenant_uuid
ORDER BY m.sequence_id ASC`

	rows, err := s.pool.Query(ctx, query, pgx.NamedArgs{
		"agent_run_id": agentRunID,
		"tenant_uuid":  tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[AgentMessageRow])
}

// GetToolCalls returns tool calls for a run (for analytics/detail view).
//
// Scoped by the same join as GetMessagesForRun.
func (s *AgentIndexStore) GetToolCalls(ctx context.Context, agentRunID int64) ([]AgentToolCallRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}

	query := `
SELECT tc.id, tc.agent_run_id, tc.sequence_id, tc.iteration, tc.tool_name,
       tc.tool_input, tc.tool_output, tc.error, tc.duration_ms, tc.created_at
FROM agent_tool_calls tc
JOIN agent_runs r ON r.id = tc.agent_run_id
WHERE tc.agent_run_id = @agent_run_id
  AND r.tenant_uuid = @tenant_uuid
ORDER BY tc.sequence_id ASC`

	rows, err := s.pool.Query(ctx, query, pgx.NamedArgs{
		"agent_run_id": agentRunID,
		"tenant_uuid":  tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowToStructByName[AgentToolCallRow])
}

// ToolPathStatsRow represents a row from the agent_tool_path_stats materialized view.
type ToolPathStatsRow struct {
	Day              time.Time         `db:"day"`
	ToolPath         string            `db:"tool_path"`
	TotalCount       int               `db:"total_count"`
	ChoiceCounts     map[string]int    `db:"choice_counts"`
	ToolDescriptions map[string]string `db:"tool_descriptions"`
}

// ToolPathStatsOptions configures filtering and pagination for GetToolPathStats.
type ToolPathStatsOptions struct {
	Page      int
	PageSize  int
	StartDate *time.Time // Filter to stats on or after this date
	EndDate   *time.Time // Filter to stats before this date
	ToolPath  string     // Filter by tool path (partial match)
}

// ToolPathStatsResult contains paginated tool path stats.
type ToolPathStatsResult struct {
	Stats      []ToolPathStatsRow
	TotalCount int
}

// GetToolPathStats returns aggregated tool path statistics from the materialized view.
func (s *AgentIndexStore) GetToolPathStats(ctx context.Context, opts ToolPathStatsOptions) (*ToolPathStatsResult, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	if opts.PageSize <= 0 {
		opts.PageSize = 25
	}
	if opts.Page <= 0 {
		opts.Page = 1
	}
	offset := (opts.Page - 1) * opts.PageSize

	// Build WHERE clause dynamically
	conditions := []string{"tenant_uuid = @tenant_uuid"}
	args := pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"limit":       opts.PageSize,
		"offset":      offset,
	}

	// Default to last 30 days if no dates specified
	if opts.StartDate == nil {
		defaultStart := time.Now().AddDate(0, 0, -30)
		opts.StartDate = &defaultStart
	}
	conditions = append(conditions, "day >= @start_date")
	args["start_date"] = *opts.StartDate

	if opts.EndDate != nil {
		conditions = append(conditions, "day < @end_date")
		args["end_date"] = *opts.EndDate
	}

	if opts.ToolPath != "" {
		conditions = append(conditions, "tool_path ~* @tool_path")
		args["tool_path"] = opts.ToolPath
	}

	whereClause := ""
	if len(conditions) > 0 {
		whereClause = "WHERE " + conditions[0]
		for i := 1; i < len(conditions); i++ {
			whereClause += " AND " + conditions[i]
		}
	}

	// Count query
	countQuery := fmt.Sprintf(`SELECT COUNT(*) FROM agent_tool_path_stats %s`, whereClause)
	var totalCount int
	err := s.pool.QueryRow(ctx, countQuery, args).Scan(&totalCount)
	if err != nil {
		return nil, fmt.Errorf("failed to count stats: %w", err)
	}

	// Data query
	dataQuery := fmt.Sprintf(`
SELECT day, tool_path, total_count, choice_counts, tool_descriptions
FROM agent_tool_path_stats
%s
ORDER BY day DESC, total_count DESC
LIMIT @limit OFFSET @offset`, whereClause)

	rows, err := s.pool.Query(ctx, dataQuery, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []ToolPathStatsRow
	for rows.Next() {
		var row ToolPathStatsRow
		var choiceCountsJSON []byte
		var toolDescriptionsJSON []byte
		if err := rows.Scan(&row.Day, &row.ToolPath, &row.TotalCount, &choiceCountsJSON, &toolDescriptionsJSON); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		if err := json.Unmarshal(choiceCountsJSON, &row.ChoiceCounts); err != nil {
			return nil, fmt.Errorf("failed to unmarshal choice_counts: %w", err)
		}
		if len(toolDescriptionsJSON) > 0 {
			if err := json.Unmarshal(toolDescriptionsJSON, &row.ToolDescriptions); err != nil {
				return nil, fmt.Errorf("failed to unmarshal tool_descriptions: %w", err)
			}
		}
		stats = append(stats, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate rows: %w", err)
	}

	return &ToolPathStatsResult{
		Stats:      stats,
		TotalCount: totalCount,
	}, nil
}

// GetDistinctChoices returns all unique final_choice values from the materialized view.
// This is used to dynamically build table columns.
func (s *AgentIndexStore) GetDistinctChoices(ctx context.Context) ([]string, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// Extract all unique keys from the choice_counts JSONB column
	query := `
SELECT DISTINCT jsonb_object_keys(choice_counts) AS choice
FROM agent_tool_path_stats
WHERE tenant_uuid = @tenant_uuid
ORDER BY choice`

	rows, err := s.pool.Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query distinct choices: %w", err)
	}
	defer rows.Close()

	var choices []string
	for rows.Next() {
		var choice string
		if err := rows.Scan(&choice); err != nil {
			return nil, fmt.Errorf("failed to scan choice: %w", err)
		}
		choices = append(choices, choice)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate choices: %w", err)
	}

	return choices, nil
}

// DurationStatsRow represents a row from the agent_run_duration_stats_hourly materialized view,
// aggregated to the requested interval.
type DurationStatsRow struct {
	Bucket      time.Time `db:"bucket"`
	MeanMinutes float64   `db:"mean_minutes"`
	P50Minutes  float64   `db:"p50_minutes"`
	P90Minutes  float64   `db:"p90_minutes"`
	P95Minutes  float64   `db:"p95_minutes"`
	RunCount    int       `db:"run_count"`
}

// GetDurationStats returns agent run duration statistics aggregated to the requested interval.
// The interval parameter controls date_trunc granularity (hour, day, week, month).
// Start and end filter the time range.
func (s *AgentIndexStore) GetDurationStats(ctx context.Context, start, end time.Time, interval string) ([]DurationStatsRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	query := `
SELECT
    date_trunc(@interval, bucket) AS bucket,
    (SUM(run_count * mean_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2) AS mean_minutes,
    (SUM(run_count * p50_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2) AS p50_minutes,
    (SUM(run_count * p90_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2) AS p90_minutes,
    (SUM(run_count * p95_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2) AS p95_minutes,
    SUM(run_count)::int AS run_count
FROM agent_run_duration_stats_hourly
WHERE tenant_uuid = @tenant_uuid
  AND bucket >= @start AND bucket < @end
GROUP BY date_trunc(@interval, bucket)
ORDER BY bucket ASC`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"interval":    interval,
		"start":       start,
		"end":         end,
	}

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query duration stats: %w", err)
	}
	defer rows.Close()

	var stats []DurationStatsRow
	for rows.Next() {
		var row DurationStatsRow
		if err := rows.Scan(&row.Bucket, &row.MeanMinutes, &row.P50Minutes, &row.P90Minutes, &row.P95Minutes, &row.RunCount); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		stats = append(stats, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate rows: %w", err)
	}

	return stats, nil
}

// OverallDurationStats represents overall duration statistics across all agent runs.
type OverallDurationStats struct {
	MeanMinutes float64 `db:"mean_minutes"`
	P50Minutes  float64 `db:"p50_minutes"`
	P90Minutes  float64 `db:"p90_minutes"`
	P95Minutes  float64 `db:"p95_minutes"`
	TotalRuns   int     `db:"total_runs"`
}

// GetOverallDurationStats returns aggregated duration statistics for the given time range from the hourly MV.
func (s *AgentIndexStore) GetOverallDurationStats(ctx context.Context, start, end time.Time) (*OverallDurationStats, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	query := `
SELECT
    COALESCE((SUM(run_count * mean_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2), 0) AS mean_minutes,
    COALESCE((SUM(run_count * p50_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2), 0) AS p50_minutes,
    COALESCE((SUM(run_count * p90_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2), 0) AS p90_minutes,
    COALESCE((SUM(run_count * p95_minutes) / NULLIF(SUM(run_count), 0))::numeric(10,2), 0) AS p95_minutes,
    COALESCE(SUM(run_count), 0)::int AS total_runs
FROM agent_run_duration_stats_hourly
WHERE tenant_uuid = @tenant_uuid
  AND bucket >= @start AND bucket < @end`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"start":       start,
		"end":         end,
	}

	var stats OverallDurationStats
	err := s.pool.QueryRow(ctx, query, args).Scan(&stats.MeanMinutes, &stats.P50Minutes, &stats.P90Minutes, &stats.P95Minutes, &stats.TotalRuns)
	if err != nil {
		return nil, fmt.Errorf("failed to query overall duration stats: %w", err)
	}

	return &stats, nil
}

// ChoiceStatsRow represents aggregated choice distribution for the pie chart.
type ChoiceStatsRow struct {
	Choice      string  `db:"choice"`
	TotalCount  int     `db:"total_count"`
	Description *string `db:"description"`
}

// GetChoiceStats returns agent choice distribution for the given time range.
func (s *AgentIndexStore) GetChoiceStats(ctx context.Context, start, end time.Time) ([]ChoiceStatsRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	query := `
SELECT
    choice,
    SUM(count)::int AS total_count,
    MAX(description) AS description
FROM agent_choice_stats_hourly
WHERE tenant_uuid = @tenant_uuid
  AND bucket >= @start AND bucket < @end
GROUP BY choice
ORDER BY choice`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"start":       start,
		"end":         end,
	}

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query choice stats: %w", err)
	}
	defer rows.Close()

	var stats []ChoiceStatsRow
	for rows.Next() {
		var row ChoiceStatsRow
		if err := rows.Scan(&row.Choice, &row.TotalCount, &row.Description); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		stats = append(stats, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate rows: %w", err)
	}

	return stats, nil
}

// ChoiceOverTimeStatsRow represents choice counts aggregated to the requested interval.
type ChoiceOverTimeStatsRow struct {
	Bucket      time.Time `db:"bucket"`
	FinalChoice string    `db:"final_choice"`
	Count       int       `db:"count"`
}

// GetChoiceOverTimeStats returns agent final choice counts over time aggregated to the requested interval.
// The interval parameter controls date_trunc granularity (hour, day, week, month).
// Start and end filter the time range.
func (s *AgentIndexStore) GetChoiceOverTimeStats(ctx context.Context, start, end time.Time, interval string) ([]ChoiceOverTimeStatsRow, error) {
	if s.pool == nil {
		return nil, fmt.Errorf("agent index store not configured")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	query := `
SELECT
    date_trunc(@interval, bucket) AS bucket,
    choice AS final_choice,
    SUM(count)::int AS count
FROM agent_choice_stats_hourly
WHERE tenant_uuid = @tenant_uuid
  AND bucket >= @start AND bucket < @end
GROUP BY date_trunc(@interval, bucket), choice
ORDER BY bucket, choice`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"interval":    interval,
		"start":       start,
		"end":         end,
	}

	rows, err := s.pool.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query choice over time stats: %w", err)
	}
	defer rows.Close()

	var stats []ChoiceOverTimeStatsRow
	for rows.Next() {
		var row ChoiceOverTimeStatsRow
		if err := rows.Scan(&row.Bucket, &row.FinalChoice, &row.Count); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		stats = append(stats, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate rows: %w", err)
	}

	return stats, nil
}
