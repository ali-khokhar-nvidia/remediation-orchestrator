// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	// Store persists deployment service generations and exact-run dependencies.
	// It does not authorize tenants; callers must enforce their tenant TOML policy.
	// Its Pool must use the NRO schema containing the Nexus lifecycle tables.
	Store struct{ Pool *pgxpool.Pool }
	// Removal identifies a service withdrawn from the deployment.
	Removal struct {
		Service Service `json:"service"`
	}
)

// Execution identifies one workflow run within a Temporal namespace. RunID
// prevents retirement from affecting a later run that reuses the workflow ID.
type Execution struct {
	Namespace  string `json:"namespace"`
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

// affectedRunSampleLimit bounds diagnostic reports, not retirement scope.
const affectedRunSampleLimit = 100

// Plan describes a proposed catalog revision with an exact affected-run count
// and a deterministic sample of at most 100 runs. Affected runs may already be
// closed if reconciliation has not settled their records. Acceptance binds
// removal approval to this exact catalog change, independently of the sample.
type Plan struct {
	PreviousRevision int64       `json:"previous_revision"`
	Revision         int64       `json:"revision"`
	Removals         []Removal   `json:"removals"`
	AffectedCount    int64       `json:"affected_count"`
	Affected         []Execution `json:"affected"`
	Acceptance       string      `json:"acceptance,omitempty"`
}

var (
	// ErrRevisionConflict means the proposed revision is stale or conflicts with
	// the stored revision. Replan against the current catalog before retrying.
	ErrRevisionConflict = errors.New("Nexus catalog revision changed; plan the deployment again")
	// ErrUnavailable means the service has no active deployment generation.
	ErrUnavailable = errors.New("Nexus service is not available in the current deployment")
	// ErrAcceptanceRequired means a removal lacks the exact acceptance token
	// returned by Plan. Apply wraps this error with the required token.
	ErrAcceptanceRequired = errors.New("Nexus dependency removal requires acceptance")
)

func removals(old, next Catalog) []Removal {
	var result []Removal
	for _, s := range old.Services {
		if !slices.Contains(next.Services, s) {
			result = append(result, Removal{Service: s})
		}
	}
	return result
}

func lockedCatalog(ctx context.Context, tx pgx.Tx, lock string) (Catalog, []byte, error) {
	rows, err := tx.Query(ctx, "SELECT revision,catalog FROM nexus_catalogs WHERE singleton FOR "+lock)
	if err != nil {
		return Catalog{}, nil, fmt.Errorf("query locked Nexus catalog: %w", err)
	}
	type catalogRow struct {
		Revision int64
		Catalog  []byte
	}
	record, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[catalogRow])
	if err != nil {
		return Catalog{}, nil, fmt.Errorf("read locked Nexus catalog: %w", err)
	}
	var c Catalog
	if err := json.Unmarshal(record.Catalog, &c); err != nil {
		return c, nil, fmt.Errorf("decode stored Nexus catalog: %w", err)
	}
	c.Revision = record.Revision
	return c, record.Catalog, nil
}

// Plan holds the same catalog lock as Apply, but never changes state. It reports
// removals even when no recorded dependencies reference the removed services.
func (s Store) Plan(ctx context.Context, next Catalog) (Plan, error) {
	return s.change(ctx, next, "", false)
}

// Apply requires the exact plan acceptance token for destructive changes.
// Reapplying an identical latest revision is idempotent; older revisions conflict.
func (s Store) Apply(ctx context.Context, next Catalog, acceptance string) (Plan, error) {
	return s.change(ctx, next, acceptance, true)
}

func (s Store) change(ctx context.Context, next Catalog, acceptance string, apply bool) (Plan, error) {
	var p Plan
	if err := next.Validate(); err != nil {
		return p, err
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return p, fmt.Errorf("begin Nexus catalog transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	old, _, err := lockedCatalog(ctx, tx, "UPDATE")
	if err != nil {
		return p, fmt.Errorf("lock Nexus catalog for change: %w", err)
	}
	p.PreviousRevision = old.Revision
	p.Revision = next.Revision
	raw, err := json.Marshal(next)
	if err != nil {
		return p, fmt.Errorf("encode proposed Nexus catalog: %w", err)
	}
	oldRaw, _ := json.Marshal(old)
	if next.Revision == old.Revision && string(raw) == string(oldRaw) {
		return p, nil
	}
	if next.Revision <= old.Revision {
		return p, ErrRevisionConflict
	}
	p.Removals = removals(old, next)
	if len(p.Removals) > 0 {
		digest := sha256.Sum256(append([]byte(fmt.Sprintf("%d:", old.Revision)), raw...))
		p.Acceptance = hex.EncodeToString(digest[:])
	}
	rows, err := tx.Query(ctx, `SELECT id,endpoint,service FROM nexus_service_generations WHERE retired_reason IS NULL ORDER BY id`)
	if err != nil {
		return p, fmt.Errorf("query active Nexus service generations: %w", err)
	}
	type generation struct {
		ID                uuid.UUID
		Endpoint, Service string
	}
	generations, err := pgx.CollectRows(rows, pgx.RowToStructByName[generation])
	if err != nil {
		return p, fmt.Errorf("read active Nexus service generations: %w", err)
	}
	retired := []uuid.UUID{}
	for _, g := range generations {
		svc := Service{Endpoint: g.Endpoint, Name: g.Service}
		if !slices.Contains(next.Services, svc) {
			retired = append(retired, g.ID)
		}
	}
	if len(retired) > 0 {
		rows, err = tx.Query(ctx, `SELECT namespace,workflow_id,run_id,count(*) OVER () FROM (
 SELECT DISTINCT namespace,workflow_id,run_id FROM nexus_dependencies
 WHERE generation_id=ANY(@generation_ids) AND NOT settled
) affected ORDER BY namespace,workflow_id,run_id LIMIT @limit`, pgx.NamedArgs{"generation_ids": retired, "limit": affectedRunSampleLimit})
		if err != nil {
			return p, fmt.Errorf("query workflows affected by Nexus retirement: %w", err)
		}
		p.Affected, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (Execution, error) {
			var e Execution
			scanErr := r.Scan(&e.Namespace, &e.WorkflowID, &e.RunID, &p.AffectedCount)
			return e, scanErr
		})
		if err != nil {
			return p, fmt.Errorf("read workflows affected by Nexus retirement: %w", err)
		}
	}
	if !apply {
		return p, nil
	}
	if p.Acceptance != "" && acceptance != p.Acceptance {
		return p, fmt.Errorf("%w %s", ErrAcceptanceRequired, p.Acceptance)
	}
	for _, g := range generations {
		if !slices.Contains(retired, g.ID) {
			continue
		}
		reason := fmt.Sprintf("Dependent Nexus service %q on endpoint %q was deregistered by deployment %q (revision %d); this workflow cannot continue", g.Service, g.Endpoint, next.Description, next.Revision)
		if _, err := tx.Exec(ctx, "UPDATE nexus_service_generations SET retired_reason=@retired_reason,retired_revision=@retired_revision,updated_at=now() WHERE id=@generation_id", pgx.NamedArgs{"generation_id": g.ID, "retired_reason": reason, "retired_revision": next.Revision}); err != nil {
			return p, fmt.Errorf("retire Nexus service generation: %w", err)
		}
	}
	for _, svc := range next.Services {
		_, err := tx.Exec(ctx, `INSERT INTO nexus_service_generations(endpoint,service,introduced_revision) VALUES(@endpoint,@service,@introduced_revision) ON CONFLICT(endpoint,service) WHERE retired_reason IS NULL DO NOTHING`, pgx.NamedArgs{"endpoint": svc.Endpoint, "service": svc.Name, "introduced_revision": next.Revision})
		if err != nil {
			return p, fmt.Errorf("register Nexus service generation: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE nexus_catalogs SET revision=@revision,catalog=@catalog,updated_at=now() WHERE singleton", pgx.NamedArgs{"revision": next.Revision, "catalog": raw}); err != nil {
		return p, fmt.Errorf("update Nexus catalog: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return p, fmt.Errorf("commit Nexus catalog change: %w", err)
	}
	return p, nil
}

// Acquire serializes with retirement. Once it succeeds, the exact caller run is
// durably indexed even if the worker crashes before emitting a Nexus command.
// It checks only deployment availability. Tenant authorization must already
// have been checked by the module before requesting admission.
func (s Store) Acquire(ctx context.Context, tenant string, svc Service, e Execution) error {
	if tenant == "" || e.Namespace == "" || e.WorkflowID == "" || e.RunID == "" {
		return fmt.Errorf("Nexus dependency requires tenant and exact execution identity")
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin Nexus dependency admission transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, _, err = lockedCatalog(ctx, tx, "SHARE"); err != nil {
		return fmt.Errorf("lock Nexus catalog for dependency admission: %w", err)
	}
	rows, err := tx.Query(ctx, `SELECT id FROM nexus_service_generations WHERE endpoint=@endpoint AND service=@service AND retired_reason IS NULL`, pgx.NamedArgs{"endpoint": svc.Endpoint, "service": svc.Name})
	if err != nil {
		return fmt.Errorf("query active Nexus service generation for dependency admission: %w", err)
	}
	id, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[uuid.UUID])
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrUnavailable
	}
	if err != nil {
		return fmt.Errorf("read active Nexus service generation for dependency admission: %w", err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO nexus_dependencies(generation_id,tenant_uuid,namespace,workflow_id,run_id) VALUES(@generation_id,@tenant_uuid,@namespace,@workflow_id,@run_id) ON CONFLICT(generation_id,namespace,workflow_id,run_id) DO NOTHING`, pgx.NamedArgs{"generation_id": id, "tenant_uuid": tenant, "namespace": e.Namespace, "workflow_id": e.WorkflowID, "run_id": e.RunID})
	if err != nil {
		return fmt.Errorf("record Nexus workflow dependency: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit Nexus dependency admission: %w", err)
	}
	return nil
}

// Pending identifies an unsettled dependency on one deployment service generation.
// A nonempty Reason records accepted retirement and permits termination of its
// run; an empty Reason allows cleanup of closed runs without terminating live ones.
type Pending struct {
	GenerationID uuid.UUID
	Execution
	Reason string
}

// pending prioritizes retirements, then the least recently checked dependencies.
// The check time persists across controller restarts so running or failing runs
// cannot repeatedly occupy the first batch and starve later records.
func (s Store) pending(ctx context.Context, namespace, tenantUUID string, limit int) ([]Pending, error) {
	args := pgx.NamedArgs{"namespace": namespace, "limit": limit, "tenant_uuid": tenantUUID}
	rows, err := s.Pool.Query(ctx, `SELECT d.generation_id,d.namespace,d.workflow_id,d.run_id,COALESCE(g.retired_reason,'') FROM nexus_dependencies d JOIN nexus_service_generations g ON g.id=d.generation_id WHERE NOT d.settled AND d.namespace=@namespace AND d.tenant_uuid=@tenant_uuid ORDER BY (g.retired_reason IS NULL),d.last_checked_at,g.id,d.workflow_id,d.run_id LIMIT @limit`, args)
	if err != nil {
		return nil, fmt.Errorf("query pending Nexus dependencies: %w", err)
	}
	pending, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Pending, error) {
		var p Pending
		scanErr := r.Scan(&p.GenerationID, &p.Namespace, &p.WorkflowID, &p.RunID, &p.Reason)
		return p, scanErr
	})
	if err != nil {
		return nil, fmt.Errorf("read pending Nexus dependencies: %w", err)
	}
	return pending, nil
}

// checked advances the scan before external I/O, including when that I/O fails
// or the activity times out. Unprocessed rows keep their earlier check times.
func (s Store) checked(ctx context.Context, p Pending) error {
	_, err := s.Pool.Exec(ctx, `UPDATE nexus_dependencies SET last_checked_at=clock_timestamp(),updated_at=now() WHERE generation_id=@generation_id AND namespace=@namespace AND workflow_id=@workflow_id AND run_id=@run_id AND NOT settled`, pgx.NamedArgs{"generation_id": p.GenerationID, "namespace": p.Namespace, "workflow_id": p.WorkflowID, "run_id": p.RunID})
	if err != nil {
		return fmt.Errorf("mark Nexus dependency checked: %w", err)
	}
	return nil
}

// Settle marks the exact service-generation/run dependency as handled. Repeated
// calls leave its update timestamp unchanged so retries do not reset retention age.
func (s Store) Settle(ctx context.Context, p Pending) error {
	_, err := s.Pool.Exec(ctx, `UPDATE nexus_dependencies SET settled=TRUE,updated_at=now() WHERE generation_id=@generation_id AND namespace=@namespace AND workflow_id=@workflow_id AND run_id=@run_id AND NOT settled`, pgx.NamedArgs{"generation_id": p.GenerationID, "namespace": p.Namespace, "workflow_id": p.WorkflowID, "run_id": p.RunID})
	if err != nil {
		return fmt.Errorf("settle Nexus dependency: %w", err)
	}
	return nil
}

// Outstanding counts retired, unsettled records for active tenants whose current
// configuration applies Nexus. Opt-out excludes records from this count without
// settling them. Re-enabling includes any retained unsettled records again;
// reconciliation already running may still settle records after opt-out.
func (s Store) Outstanding(ctx context.Context, revision int64) (int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT d.tenant_uuid::text, c.config_toml, count(*)
 FROM nexus_dependencies d JOIN nexus_service_generations g ON g.id=d.generation_id
 JOIN tenants t ON t.uuid=d.tenant_uuid AND t.deleted_at IS NULL AND t.status='active'
 JOIN tenant_configs c ON c.id=t.active_config_id
 WHERE NOT d.settled AND g.retired_revision<=@revision
 GROUP BY d.tenant_uuid,c.config_toml`, pgx.NamedArgs{"revision": revision})
	if err != nil {
		return 0, fmt.Errorf("query outstanding Nexus dependencies: %w", err)
	}
	type tenantCount struct {
		Tenant string
		Config string
		Count  int64
	}
	counts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[tenantCount])
	if err != nil {
		return 0, fmt.Errorf("read outstanding Nexus dependencies: %w", err)
	}
	var count int64
	for _, entry := range counts {
		// Only inspect module presence. Service configuration and placeholders are
		// interpreted by the ordinary module loader, not by retirement status.
		metadata, err := toml.Decode(entry.Config, &struct{}{})
		if err != nil {
			return 0, fmt.Errorf("read active module configuration for tenant %s: %w", entry.Tenant, err)
		}
		if metadata.IsDefined("modules", "nexus") {
			count += entry.Count
		}
	}
	return count, nil
}
