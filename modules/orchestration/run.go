// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// runDB admits both a pool and a transaction, allowing acceptance to commit
// with any module-specific record in the caller's transaction.
type runDB interface {
	Begin(context.Context) (pgx.Tx, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// IngestionState tracks admission of a triggering fact. Accepted flows continue
// executing under their fact-driven workflow module's execution status.
type IngestionState string

const (
	// Ingesting is the initial state, before the flow accepts or skips a fact.
	Ingesting IngestionState = "INGESTING"
	// Blocked is a definite pre-start deferral awaiting another matching fact poll.
	Blocked IngestionState = "BLOCKED"
	// Accepted means admission committed, together with any initial flow-specific record.
	Accepted IngestionState = "ACCEPTED"
	// Skipped means admission ended without accepting the fact for module execution.
	Skipped IngestionState = "SKIPPED"
	// IngestionFailed means ingestion failed before acceptance or skipping.
	IngestionFailed IngestionState = "INGESTION_FAILED"
	// IngestionTimeout means the ingestion deadline expired before a decision.
	IngestionTimeout IngestionState = "INGESTION_TIMEOUT"
)

// Run tracks a fact-triggered workflow and its pre-start retries. Fact-driven
// modules embed it alongside their typed context. ID identifies this run, while
// TemporalRunID identifies its Temporal execution after a confirmed start.
// TenantUUID, OrchestrationType, and WorkflowID identify a run uniquely.
//
// Run is a data contract; persistence and lifecycle transitions must enforce
// admission invariants, including atomic acceptance with any flow-specific record creation.
type Run struct {
	ID                uuid.UUID `json:"id" db:"id"`
	TenantUUID        uuid.UUID `json:"tenant_uuid" db:"tenant_uuid"`
	OrchestrationType string    `json:"orchestration_type" db:"orchestration_type"`

	ScriptID     uuid.UUID `json:"script_id" db:"script_id"`
	ScriptName   string    `json:"script_name" db:"script_name"`
	CallbackName string    `json:"callback_name" db:"callback_name"`
	WorkflowName string    `json:"workflow_name" db:"workflow_name"`

	// Source is knowledge.Fact.System; Fact is the selected catalog label.
	// SystemKey identifies the provider record within the tenant and source.
	Source    string `json:"source" db:"source"`
	Fact      string `json:"fact" db:"fact"`
	SystemKey string `json:"system_key" db:"system_key"`
	// FactObservedAt is the triggering knowledge.Fact.ValidFrom timestamp.
	// Workflow identity includes it so polling the same fact again does not
	// trigger another flow. An updated fact with a later timestamp remains eligible.
	// This is not the time the controller polls the fact.
	FactObservedAt time.Time `json:"fact_observed_at" db:"fact_observed_at"`

	// WorkflowID is deterministic. TemporalRunID is absent until Temporal confirms a start.
	WorkflowID    string  `json:"workflow_id" db:"workflow_id"`
	TemporalRunID *string `json:"temporal_run_id,omitempty" db:"temporal_run_id"`
	// LaunchAttemptedAt is recorded before calling the executor. A crash can occur
	// before the call, so a non-nil value means a start may have been attempted.
	LaunchAttemptedAt *time.Time `json:"launch_attempted_at,omitempty" db:"launch_attempted_at"`

	// IngestionDeadline bounds the active admission attempt. Claiming a blocked
	// retry refreshes it; uncertain starts retain their original cutoff.
	IngestionDeadline time.Time      `json:"ingestion_deadline" db:"ingestion_deadline"`
	IngestionState    IngestionState `json:"ingestion_state" db:"ingestion_state"`
	// IngestionReason explains the admission outcome or current blocking reason. This contract imposes no
	// length limit; the run store persists it as PostgreSQL text.
	IngestionReason string    `json:"ingestion_reason" db:"ingestion_reason"`
	CreatedAt       time.Time `json:"created_at" db:"created_at"`
	UpdatedAt       time.Time `json:"updated_at" db:"updated_at"`
	// IngestionCompletedAt is set when admission ends in acceptance, skipping,
	// failure, or timeout. Accepted flows can continue module-specific work;
	// their fact-driven workflow module tracks execution completion separately.
	IngestionCompletedAt *time.Time `json:"ingestion_completed_at,omitempty" db:"ingestion_completed_at"`
}

var (
	// ErrRunNotFound means no run exists in the requesting tenant and module.
	ErrRunNotFound = errors.New("orchestration run not found")
	// ErrRunConflict means the run no longer permits the requested update.
	ErrRunConflict = errors.New("orchestration run update conflicts with committed state")
)

// RunStore persists shared run bookkeeping without performing provider work.
// Every operation requires a tenant UUID in its context.
type RunStore struct {
	db runDB
}

// NewRunStore binds a non-nil pgx pool or transaction. If accepting a candidate
// also creates a module-specific record, use a transaction-backed store so both
// changes commit together.
func NewRunStore(db runDB) *RunStore {
	return &RunStore{db: db}
}

// Insert creates an INGESTING run before Temporal starts. The bool is true only
// for a new row. A repeated identity returns the existing run without changing
// its metadata or deadline. IDs and bookkeeping timestamps are database-generated.
func (s *RunStore) Insert(ctx context.Context, run Run) (*Run, bool, error) {
	tenantUUID, err := runTenantUUID(ctx)
	if err != nil {
		return nil, false, err
	}
	if run.TenantUUID != uuid.Nil && run.TenantUUID != tenantUUID {
		return nil, false, fmt.Errorf("run tenant does not match context tenant")
	}
	if err = validateNewRun(run); err != nil {
		return nil, false, err
	}
	args := pgx.NamedArgs{
		"tenant_uuid": tenantUUID, "orchestration_type": run.OrchestrationType,
		"script_id": run.ScriptID, "script_name": run.ScriptName,
		"callback_name": run.CallbackName, "workflow_name": run.WorkflowName,
		"source": run.Source, "fact": run.Fact, "system_key": run.SystemKey,
		"fact_observed_at": run.FactObservedAt,
		"workflow_id":      run.WorkflowID, "ingestion_deadline": run.IngestionDeadline,
	}
	stored, err := s.queryRun(ctx, `
		INSERT INTO orchestration_runs (
			tenant_uuid, orchestration_type, script_id, script_name, callback_name,
			workflow_name, source, fact, system_key, fact_observed_at,
			workflow_id, ingestion_deadline
		) VALUES (
			@tenant_uuid, @orchestration_type, @script_id, @script_name, @callback_name,
			@workflow_name, @source, @fact, @system_key, @fact_observed_at,
			@workflow_id, @ingestion_deadline
		)
		ON CONFLICT (tenant_uuid, orchestration_type, workflow_id) DO NOTHING
		RETURNING *`, args)
	if errors.Is(err, pgx.ErrNoRows) {
		stored, err = s.Get(ctx, run.OrchestrationType, run.WorkflowID)
		return stored, false, err
	}
	if err != nil {
		return nil, false, fmt.Errorf("insert orchestration run: %w", err)
	}
	return stored, true, nil
}

// Get loads a run using the context tenant and its module-qualified workflow ID.
// It returns ErrRunNotFound when that identity does not exist.
func (s *RunStore) Get(ctx context.Context, orchestrationType, workflowID string) (*Run, error) {
	return s.get(ctx, orchestrationType, workflowID, false)
}

// GetForUpdate locks the run until the caller's transaction ends, allowing
// admission checks and updates to serialize with deadline reconciliation.
// The store must be constructed with a pgx transaction.
func (s *RunStore) GetForUpdate(ctx context.Context, orchestrationType, workflowID string) (*Run, error) {
	if _, ok := s.db.(pgx.Tx); !ok {
		return nil, fmt.Errorf("locking an orchestration run requires a transaction")
	}
	return s.get(ctx, orchestrationType, workflowID, true)
}

func (s *RunStore) get(ctx context.Context, orchestrationType, workflowID string, lock bool) (*Run, error) {
	args, err := runIdentityArgs(ctx, orchestrationType, workflowID)
	if err != nil {
		return nil, err
	}
	query := `
		SELECT * FROM orchestration_runs
		WHERE tenant_uuid = @tenant_uuid
		  AND orchestration_type = @orchestration_type AND workflow_id = @workflow_id`
	if lock {
		query += " FOR UPDATE"
	}
	run, err := s.queryRun(ctx, query, args)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get orchestration run: %w", err)
	}
	return run, nil
}

// MarkBlocked records a proven pre-start rejection, including one racing with
// ingestion timeout. Callers must never use it for an uncertain start. The run's
// ID and deadline protect completed decisions and newer retries from stale callers.
func (s *RunStore) MarkBlocked(ctx context.Context, run *Run, reason string) (*Run, error) {
	if run == nil || run.ID == uuid.Nil || strings.TrimSpace(reason) == "" {
		return nil, fmt.Errorf("blocked run and reason are required")
	}
	args, err := runIdentityArgs(ctx, run.OrchestrationType, run.WorkflowID)
	if err != nil {
		return nil, err
	}
	args["id"], args["deadline"], args["reason"] = run.ID, run.IngestionDeadline, reason
	blocked, err := s.queryRun(ctx, `UPDATE orchestration_runs
		SET ingestion_state = 'BLOCKED', ingestion_reason = @reason,
		    launch_attempted_at = NULL, ingestion_completed_at = NULL, updated_at = clock_timestamp()
		WHERE tenant_uuid = @tenant_uuid AND orchestration_type = @orchestration_type
		  AND workflow_id = @workflow_id AND id = @id AND ingestion_deadline = @deadline
		  AND temporal_run_id IS NULL AND ingestion_state IN ('INGESTING', 'INGESTION_TIMEOUT')
		RETURNING *`, args)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: run cannot be blocked", ErrRunConflict)
	}
	if err != nil {
		return nil, fmt.Errorf("mark run blocked: %w", err)
	}
	return blocked, nil
}

// ClaimBlocked claims a retry from a new-run candidate with refreshed registration
// metadata and deadline. ID and UpdatedAt identify the observed blocked row.
// A lost claim returns false; only the successful claimant may prepare and launch.
func (s *RunStore) ClaimBlocked(ctx context.Context, run Run) (*Run, bool, error) {
	args, err := runIdentityArgs(ctx, run.OrchestrationType, run.WorkflowID)
	if err != nil {
		return nil, false, err
	}
	if run.ID == uuid.Nil || run.UpdatedAt.IsZero() {
		return nil, false, fmt.Errorf("blocked run ID and update time are required")
	}
	if err = validateNewRun(run); err != nil {
		return nil, false, err
	}
	args["id"], args["updated_at"] = run.ID, run.UpdatedAt
	args["script_id"], args["workflow_name"], args["fact"] = run.ScriptID, run.WorkflowName, run.Fact
	args["script_name"], args["callback_name"] = run.ScriptName, run.CallbackName
	args["source"], args["system_key"], args["observed_at"] = run.Source, run.SystemKey, run.FactObservedAt
	args["deadline"] = run.IngestionDeadline
	claimed, err := s.queryRun(ctx, `UPDATE orchestration_runs
		SET ingestion_state = 'INGESTING', ingestion_reason = '', script_id = @script_id,
		    workflow_name = @workflow_name, fact = @fact,
		    ingestion_deadline = @deadline, updated_at = clock_timestamp()
		WHERE tenant_uuid = @tenant_uuid AND orchestration_type = @orchestration_type
		  AND workflow_id = @workflow_id AND id = @id AND updated_at = @updated_at
		  AND script_name = @script_name AND callback_name = @callback_name
		  AND source = @source AND system_key = @system_key AND fact_observed_at = @observed_at
		  AND ingestion_state = 'BLOCKED' AND temporal_run_id IS NULL
		  AND launch_attempted_at IS NULL AND @deadline > clock_timestamp()
		  AND @deadline <> ingestion_deadline
		RETURNING *`, args)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("claim blocked run: %w", err)
	}
	return claimed, true, nil
}

// MarkLaunchAttempted authorizes one executor call before the ingestion deadline.
// Repeated attempts and runs no longer awaiting admission return ErrRunConflict;
// an existing attempt must be reconciled rather than used to authorize a new call.
func (s *RunStore) MarkLaunchAttempted(ctx context.Context, orchestrationType, workflowID string) (*Run, error) {
	args, err := runIdentityArgs(ctx, orchestrationType, workflowID)
	if err != nil {
		return nil, err
	}
	run, err := s.queryRun(ctx, `
		UPDATE orchestration_runs
		SET launch_attempted_at = clock_timestamp(), updated_at = now()
		WHERE tenant_uuid = @tenant_uuid
		  AND orchestration_type = @orchestration_type AND workflow_id = @workflow_id
		  AND ingestion_state = 'INGESTING' AND ingestion_deadline > clock_timestamp()
		  AND launch_attempted_at IS NULL AND temporal_run_id IS NULL
		RETURNING *`, args)
	if errors.Is(err, pgx.ErrNoRows) {
		if _, getErr := s.Get(ctx, orchestrationType, workflowID); getErr != nil {
			return nil, getErr
		}
		return nil, fmt.Errorf("%w: launch is already attempted, expired, or decided", ErrRunConflict)
	}
	if err != nil {
		return nil, fmt.Errorf("mark launch attempted: %w", err)
	}
	return run, nil
}

// SetTemporalRunID records a confirmed start independently of admission state.
// Repeating the same ID is safe; replacing an authoritative ID is rejected.
// It may be called after admission completes when launch bookkeeping is delayed.
func (s *RunStore) SetTemporalRunID(ctx context.Context, orchestrationType, workflowID, temporalRunID string) (*Run, error) {
	args, err := runIdentityArgs(ctx, orchestrationType, workflowID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(temporalRunID) == "" {
		return nil, fmt.Errorf("Temporal run ID must not be empty")
	}
	args["temporal_run_id"] = temporalRunID
	run, err := s.queryRun(ctx, `
		UPDATE orchestration_runs
		SET temporal_run_id = @temporal_run_id, updated_at = now()
		WHERE tenant_uuid = @tenant_uuid
		  AND orchestration_type = @orchestration_type AND workflow_id = @workflow_id
		  AND temporal_run_id IS NULL AND ingestion_state <> 'BLOCKED'
		RETURNING *`, args)
	if errors.Is(err, pgx.ErrNoRows) {
		run, err = s.Get(ctx, orchestrationType, workflowID)
		if err != nil {
			return nil, err
		}
		if run.TemporalRunID != nil && *run.TemporalRunID == temporalRunID {
			return run, nil
		}
		return nil, fmt.Errorf("%w: different Temporal run ID", ErrRunConflict)
	}
	if err != nil {
		return nil, fmt.Errorf("set Temporal run ID: %w", err)
	}
	return run, nil
}

// TransitionIngestion commits one terminal admission decision. The bool reports
// whether this call changed the state, allowing metrics to count committed
// transitions only. Repeating the same state and reason preserves timestamps.
// When using a transaction, emit metrics only after the caller commits it.
// Deadline enforcement belongs to the caller; this method only records the decision.
func (s *RunStore) TransitionIngestion(ctx context.Context, orchestrationType, workflowID string, state IngestionState, reason string) (*Run, bool, error) {
	args, err := runIdentityArgs(ctx, orchestrationType, workflowID)
	if err != nil {
		return nil, false, err
	}
	switch state {
	case Accepted, Skipped, IngestionFailed, IngestionTimeout:
	default:
		return nil, false, fmt.Errorf("invalid terminal ingestion state %q", state)
	}
	if state == Skipped && strings.TrimSpace(reason) == "" {
		return nil, false, fmt.Errorf("skip reason must not be empty")
	}
	args["state"], args["reason"] = state, reason
	run, err := s.queryRun(ctx, `
		UPDATE orchestration_runs
		SET ingestion_state = @state, ingestion_reason = @reason,
		    ingestion_completed_at = now(), updated_at = now()
		WHERE tenant_uuid = @tenant_uuid
		  AND orchestration_type = @orchestration_type AND workflow_id = @workflow_id
		  AND ingestion_state = 'INGESTING'
		RETURNING *`, args)
	if errors.Is(err, pgx.ErrNoRows) {
		run, err = s.Get(ctx, orchestrationType, workflowID)
		if err != nil {
			return nil, false, err
		}
		if run.IngestionState == state && run.IngestionReason == reason {
			return run, false, nil
		}
		return nil, false, fmt.Errorf("%w: ingestion is already %s", ErrRunConflict, run.IngestionState)
	}
	if err != nil {
		return nil, false, fmt.Errorf("transition ingestion: %w", err)
	}
	return run, true, nil
}

// ListPending returns runs requiring admission or launch reconciliation for the
// context tenant and orchestration type. It includes all INGESTING runs, plus
// ACCEPTED runs without a confirmed Temporal run ID, and INGESTION_TIMEOUT runs
// with an attempted but unconfirmed launch. BLOCKED runs are retried by fact
// polling; they and known-unlaunched timeouts are excluded from this list.
// Results are ordered by creation time and ID; this method does not lock or
// change runs, so callers must handle concurrent state changes.
func (s *RunStore) ListPending(ctx context.Context, orchestrationType string) ([]*Run, error) {
	tenantID, err := runTenantUUID(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.Query(ctx, `SELECT * FROM orchestration_runs
		WHERE tenant_uuid = @tenant_uuid AND orchestration_type = @orchestration_type
		AND (ingestion_state = 'INGESTING' OR (temporal_run_id IS NULL
		AND (ingestion_state = 'ACCEPTED' OR
		(ingestion_state = 'INGESTION_TIMEOUT' AND launch_attempted_at IS NOT NULL))))
		ORDER BY created_at, id`, pgx.NamedArgs{"tenant_uuid": tenantID, "orchestration_type": orchestrationType})
	if err != nil {
		return nil, fmt.Errorf("list pending orchestration runs: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[Run])
}

// queryRun requires exactly one row so missing or ambiguous identities surface as errors.
func (s *RunStore) queryRun(ctx context.Context, query string, args pgx.NamedArgs) (*Run, error) {
	rows, err := s.db.Query(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return pgx.CollectExactlyOneRow(rows, pgx.RowToAddrOfStructByName[Run])
}

// runTenantUUID requires an explicit tenant to prevent unscoped run access.
func runTenantUUID(ctx context.Context) (uuid.UUID, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContext(ctx)
	if tenantUUID == nil || *tenantUUID == uuid.Nil {
		return uuid.Nil, fmt.Errorf("orchestration run requires a tenant UUID in context")
	}
	return *tenantUUID, nil
}

// runIdentityArgs qualifies workflow identity by tenant and module for store queries.
func runIdentityArgs(ctx context.Context, orchestrationType, workflowID string) (pgx.NamedArgs, error) {
	tenantUUID, err := runTenantUUID(ctx)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(orchestrationType) == "" || strings.TrimSpace(workflowID) == "" {
		return nil, fmt.Errorf("orchestration type and workflow ID are required")
	}
	return pgx.NamedArgs{"tenant_uuid": tenantUUID, "orchestration_type": orchestrationType, "workflow_id": workflowID}, nil
}

// validateNewRun prevents incomplete identities or precommitted outcomes on insert.
func validateNewRun(run Run) error {
	for _, field := range []struct{ name, value string }{
		{"orchestration type", run.OrchestrationType},
		{"workflow ID", run.WorkflowID},
		{"script name", run.ScriptName},
		{"callback name", run.CallbackName},
		{"workflow name", run.WorkflowName},
		{"source", run.Source},
		{"fact", run.Fact},
		{"system key", run.SystemKey},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("run %s must not be empty", field.name)
		}
	}
	if run.ScriptID == uuid.Nil || run.FactObservedAt.IsZero() || run.IngestionDeadline.IsZero() {
		return fmt.Errorf("run script ID, fact observation time, and ingestion deadline are required")
	}
	if run.IngestionState != "" && run.IngestionState != Ingesting || run.TemporalRunID != nil || run.LaunchAttemptedAt != nil || run.IngestionCompletedAt != nil || run.IngestionReason != "" {
		return fmt.Errorf("new runs must be INGESTING without a Temporal execution or admission outcome")
	}
	return nil
}
