// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pgxstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"

	"github.com/exaring/otelpgx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	pgxUUID "github.com/vgarvardt/pgx-google-uuid/v5"
)

type PGXStore struct {
	p      *pgxpool.Pool
	rt     *scriptrt.Runtime
	logger *slog.Logger

	// tenantRuntimeBuilder, when set, returns a per-tenant *scriptrt.Runtime
	// for non-default tenants. Used to load tenant-scoped scripts so they see
	// their own modules. Default tenant always uses rt.
	tenantRuntimeBuilder func(context.Context, string) (*scriptrt.Runtime, error)
}

// StoreOption modifies the parsed pgx configuration before pool creation.
type StoreOption func(*pgxpool.Config) error

// WithMaxConnections caps the pool when positive. Zero leaves pgx defaults and
// connection-string options unchanged.
func WithMaxConnections(maxConnections int) StoreOption {
	return func(config *pgxpool.Config) error {
		if maxConnections < 0 {
			return errors.New("database pool max connections must not be negative")
		}
		if maxConnections > math.MaxInt32 {
			return fmt.Errorf("database pool max connections must not exceed %d", math.MaxInt32)
		}
		if maxConnections > 0 {
			config.MaxConns = int32(maxConnections)
		}
		return nil
	}
}

func NewPGXStore(ctx context.Context, connString string, rt *scriptrt.Runtime, logger *slog.Logger, options ...StoreOption) (*PGXStore, func(), error) {
	pgxConfig, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create pgxpool config: %w", err)
	}
	for _, option := range options {
		if optionErr := option(pgxConfig); optionErr != nil {
			return nil, nil, fmt.Errorf("failed to configure pgxpool: %w", optionErr)
		}
	}

	pgxConfig.ConnConfig.Tracer = otelpgx.NewTracer()

	// this makes sure that pgx correctly interoperates with github.com/google/uuid
	pgxConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		pgxUUID.Register(conn.TypeMap())
		return nil
	}

	pgxConnPool, err := pgxpool.NewWithConfig(ctx, pgxConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create pgxpool connection pool: %w", err)
	}

	if err := otelpgx.RecordStats(pgxConnPool); err != nil {
		pgxConnPool.Close()
		return nil, nil, fmt.Errorf("unable to record database stats: %w", err)
	}

	return &PGXStore{
		p:      pgxConnPool,
		rt:     rt,
		logger: logger,
	}, func() { pgxConnPool.Close() }, nil
}

// SetTenantRuntimeBuilder injects a function that builds a per-tenant
// *scriptrt.Runtime from a tenant ID. Used by entrypoint-loading methods to
// load tenant-scoped scripts against the right runtime. Default tenant always
// uses p.rt; this builder is only consulted for non-default tenants.
func (p *PGXStore) SetTenantRuntimeBuilder(rb func(context.Context, string) (*scriptrt.Runtime, error)) {
	p.tenantRuntimeBuilder = rb
}

// runtimeForTenant returns the runtime used to load scripts for the given
// tenant. Default tenant uses p.rt; non-default tenants use the injected
// builder. Returns an error for non-default tenants without a builder
// configured — that combination indicates a wiring bug.
func (p *PGXStore) runtimeForTenant(ctx context.Context, tenantUUID string) (*scriptrt.Runtime, error) {
	if tenantUUID == "" || tenantUUID == tenant.DefaultTenantUUID.String() {
		return p.rt, nil
	}
	if p.tenantRuntimeBuilder == nil {
		return nil, fmt.Errorf("no tenant runtime builder configured but request is for non-default tenant %q", tenantUUID)
	}
	return p.tenantRuntimeBuilder(ctx, tenantUUID)
}

// txCtxKey is used to store a transaction in context
type txCtxKey struct{}

// RunInTransaction executes the given function within a database transaction.
// If the function returns an error, the transaction is rolled back.
// Otherwise, the transaction is committed.
func (p *PGXStore) RunInTransaction(ctx context.Context, fn func(context.Context) error) error {
	return pgx.BeginFunc(ctx, p.p, func(tx pgx.Tx) error {
		txCtx := context.WithValue(ctx, txCtxKey{}, tx)
		return fn(txCtx)
	})
}

// Querier interface abstracts pgx.Tx and pgxpool.Pool for database operations
type Querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// getQuerier returns the transaction from context if present, otherwise the pool.
// This allows methods to work with either a transaction (when called within RunInTransaction)
// or directly with the pool (when called standalone).
func (p *PGXStore) getQuerier(ctx context.Context) Querier {
	if tx, ok := ctx.Value(txCtxKey{}).(pgx.Tx); ok {
		return tx
	}
	return p.p
}

func (p *PGXStore) GetScript(ctx context.Context, id uuid.UUID) (*scriptrt.Script, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)

	rows, err := q.Query(ctx,
		"select id, created_at, name, contents, contents_sha256, tags, archived_at, COALESCE(created_by, '') AS created_by, COALESCE(archived_by, '') AS archived_by, tenant_uuid from scripts where id = @scriptID and archived_at is null and tenant_uuid = @tenant_uuid",
		pgx.NamedArgs{"scriptID": id, "tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to start query from DB: %w", err)
	}
	script, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[scriptrt.Script])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrRowNotFound
		}
		return nil, fmt.Errorf("failed to collect row from DB: %w", err)
	}
	return &script, nil
}

func (p *PGXStore) GetAllScripts(ctx context.Context, scriptName string) ([]*scriptrt.Script, error) {
	// note that contents are not returned in this query because we will never need to display all of them at once.
	// if you need the contents, fetch individual scripts separately
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx,
		"select id, created_at, name, '' as contents, contents_sha256, tags, archived_at, COALESCE(created_by, '') AS created_by, COALESCE(archived_by, '') AS archived_by, tenant_uuid from scripts where name = @scriptName and archived_at is null and tenant_uuid = @tenant_uuid order by created_at",
		pgx.NamedArgs{"scriptName": scriptName, "tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to start query from DB: %w", err)
	}
	scripts, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[scriptrt.Script])
	if err != nil {
		return nil, fmt.Errorf("failed to collect rows from DB: %w", err)
	}
	return scripts, nil
}

func (p *PGXStore) GetLatestVersionOfScript(ctx context.Context, scriptName string) (*scriptrt.Script, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	// "Latest" means the tenant's active script, not the newest stored version.
	rows, err := q.Query(ctx,
		`SELECT id, created_at, name, contents, contents_sha256, tags, archived_at,
			COALESCE(created_by, '') AS created_by,
			COALESCE(archived_by, '') AS archived_by,
			tenant_uuid
		 FROM tenant_visible_scripts
		 WHERE name = @scriptName
		   AND tenant_uuid = @tenant_uuid
		 ORDER BY created_at DESC, id DESC
		 LIMIT 1`,
		pgx.NamedArgs{"scriptName": scriptName, "tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to start query from DB: %w", err)
	}
	script, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[scriptrt.Script])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrRowNotFound
		}
		return nil, fmt.Errorf("failed to collect row from DB: %w", err)
	}
	return &script, nil
}

func (p *PGXStore) GetAllScriptNames(ctx context.Context) ([]string, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	// List only scripts in the tenant's active set; staged scripts stay hidden.
	rows, err := q.Query(ctx,
		`SELECT DISTINCT name
		 FROM tenant_visible_scripts
		 WHERE tenant_uuid = @tenant_uuid
		 ORDER BY name`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query script names from DB: %w", err)
	}

	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("failed to scan script name: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating script names: %w", err)
	}

	return names, nil
}

func (p *PGXStore) AddNewScript(ctx context.Context, scriptName string, scriptContents string, createdBy string) (*scriptrt.Script, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(
		ctx,
		tenant.DefaultTenantUUID,
	)
	var script scriptrt.Script
	// Direct uploads create legacy scripts and are blocked for release-managed tenants.
	err := p.withLegacyScriptMutation(ctx, func(txCtx context.Context) error {
		rows, queryErr := p.getQuerier(txCtx).Query(
			txCtx,
			`INSERT INTO scripts (name, contents, created_by, tenant_uuid)
			 VALUES (@scriptName, @scriptContents, NULLIF(@createdBy, ''), @tenant_uuid)
			 RETURNING id, created_at, name, contents, contents_sha256, tags, archived_at,
				COALESCE(created_by, '') AS created_by,
				COALESCE(archived_by, '') AS archived_by,
				tenant_uuid`,
			pgx.NamedArgs{
				"scriptName":     scriptName,
				"scriptContents": scriptContents,
				"createdBy":      createdBy,
				"tenant_uuid":    tenantUUID,
			},
		)
		if queryErr != nil {
			return fmt.Errorf("failed to create new row in DB: %w", queryErr)
		}
		script, queryErr = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[scriptrt.Script])
		if queryErr != nil {
			return fmt.Errorf("failed to get created row from DB: %w", queryErr)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &script, nil
}

func (p *PGXStore) WriteScriptsAtomically(ctx context.Context, writes []store.ScriptWrite, createdBy string) ([]*scriptrt.Script, error) {
	if len(writes) == 0 {
		return []*scriptrt.Script{}, nil
	}

	applied := make([]*scriptrt.Script, 0, len(writes))
	err := p.RunInTransaction(ctx, func(txCtx context.Context) error {
		batchIDs := make(map[string]uuid.UUID, len(writes))

		for _, write := range writes {
			script, err := p.AddNewScript(txCtx, write.ScriptName, write.ScriptContents, createdBy)
			if err != nil {
				return fmt.Errorf("script %q: failed to persist script: %w", write.ScriptName, err)
			}
			batchIDs[write.ScriptName] = script.ID

			edges := make([]scriptrt.DependencyEdge, len(write.DependencyEdges))
			for i, e := range write.DependencyEdges {
				edges[i] = e
				if edges[i].DependencyScriptID == uuid.Nil {
					id, ok := batchIDs[e.Name]
					if !ok {
						return fmt.Errorf("script %q: in-batch dependency %q has no resolved id (writes must be topo-sorted)", write.ScriptName, e.Name)
					}
					edges[i].DependencyScriptID = id
				}
			}

			if err := p.InsertScriptDependencies(txCtx, script.ID, edges, createdBy); err != nil {
				return fmt.Errorf("script %q: failed to persist dependencies: %w", write.ScriptName, err)
			}

			if write.LatestTrafficPercentage != nil {
				if err := p.UpdateVersionTrafficPercentage(
					txCtx,
					script.ID,
					store.ScriptVersionDesignationLatest,
					*write.LatestTrafficPercentage,
					createdBy,
				); err != nil {
					return fmt.Errorf("script %q: failed to update traffic percentage: %w", write.ScriptName, err)
				}
			}

			applied = append(applied, script)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return applied, nil
}

func (p *PGXStore) InsertScriptDependencies(ctx context.Context, scriptID uuid.UUID, edges []scriptrt.DependencyEdge, createdBy string) error {
	if len(edges) == 0 {
		return nil
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(
		ctx,
		tenant.DefaultTenantUUID,
	)
	// Direct dependency writes may link only legacy scripts in this tenant.
	return p.withLegacyScriptMutation(ctx, func(txCtx context.Context) error {
		q := p.getQuerier(txCtx)
		for _, edge := range edges {
			if edge.DependencyScriptID == uuid.Nil {
				return fmt.Errorf("dependency %q for script %s has zero DependencyScriptID; resolve in-batch edges before insert", edge.Name, scriptID)
			}
			tag, err := q.Exec(txCtx,
				`WITH valid_edge AS (
			   SELECT dependency.id AS dependency_script_id
			   FROM scripts dependent
			   JOIN scripts dependency ON dependency.id = @depID
			   WHERE dependent.id = @scriptID
			     AND dependent.archived_at IS NULL
			     AND dependent.script_release_id IS NULL
			     AND dependency.archived_at IS NULL
			     AND dependency.script_release_id IS NULL
			     AND dependency.name = @depName
			     AND dependency.tenant_uuid = dependent.tenant_uuid
			     AND dependent.tenant_uuid = @tenant_uuid
			 )
			 INSERT INTO script_dependencies (dependent_script_id, dependency_script_name, dependency_script_id, created_by)
			 SELECT @scriptID, @depName, dependency_script_id, NULLIF(@createdBy, '')
			 FROM valid_edge
			 ON CONFLICT (dependent_script_id, dependency_script_name) DO UPDATE
			   SET dependency_script_id = EXCLUDED.dependency_script_id`,
				pgx.NamedArgs{
					"scriptID":    scriptID,
					"depName":     edge.Name,
					"depID":       edge.DependencyScriptID,
					"createdBy":   createdBy,
					"tenant_uuid": tenantUUID,
				},
			)
			if err != nil {
				return fmt.Errorf("failed to insert dependency %q for script %s: %w", edge.Name, scriptID, err)
			}
			if tag.RowsAffected() == 0 {
				return fmt.Errorf("dependency %q for script %s does not match a legacy script with id %s", edge.Name, scriptID, edge.DependencyScriptID)
			}
		}
		return nil
	})
}

func (p *PGXStore) GetScriptDependencies(ctx context.Context, scriptID uuid.UUID) ([]scriptrt.DependencyEdge, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	// Resolve unpinned dependencies to the active script, never a staged version.
	rows, err := q.Query(ctx,
		`SELECT
		   sd.dependency_script_name AS name,
		   COALESCE(
		     sd.dependency_script_id,
		     latest_dependency.id,
		     '00000000-0000-0000-0000-000000000000'::uuid
		   ) AS dependency_script_id,
		   CASE
		     WHEN sd.dependency_script_id IS NOT NULL THEN 'pinned'
		     WHEN latest_dependency.id IS NOT NULL THEN 'latest'
		     ELSE 'missing'
		   END AS resolution
		 FROM script_dependencies sd
		 JOIN scripts dependent ON dependent.id = sd.dependent_script_id
		 LEFT JOIN LATERAL (
		   SELECT visible.id
		   FROM tenant_visible_scripts visible
		   WHERE sd.dependency_script_id IS NULL
		     AND visible.name = sd.dependency_script_name
		     AND visible.tenant_uuid = dependent.tenant_uuid
		   LIMIT 1
		 ) latest_dependency ON true
		 WHERE sd.dependent_script_id = @scriptID
		   AND dependent.archived_at IS NULL
		   AND dependent.tenant_uuid = @tenant_uuid
		 ORDER BY sd.dependency_script_name`,
		pgx.NamedArgs{"scriptID": scriptID, "tenant_uuid": tenantUUID},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query dependencies for script %s: %w", scriptID, err)
	}

	edges, err := pgx.CollectRows(rows, pgx.RowToStructByName[scriptrt.DependencyEdge])
	if err != nil {
		return nil, fmt.Errorf("failed to collect dependency edges for script %s: %w", scriptID, err)
	}
	for _, e := range edges {
		if e.Resolution == scriptrt.DependencyResolutionMissing {
			return nil, fmt.Errorf("dependency %q of script %s has no pinned id and no latest version exists", e.Name, scriptID)
		}
	}
	return edges, nil
}

func (p *PGXStore) GetFeatureFlag(ctx context.Context, flagName string) (bool, error) {
	q := p.getQuerier(ctx)
	var enabled bool
	err := q.QueryRow(ctx,
		"SELECT flag_value FROM boolean_feature_flags WHERE tenant_uuid = @tenant_uuid AND flag_name = @flag_name AND deleted_at IS NULL",
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"flag_name":   flagName,
		}).Scan(&enabled)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("failed to get feature flag %s: %w", flagName, err)
	}
	return enabled, nil
}

func (p *PGXStore) FeatureFlagExists(ctx context.Context, flagName string) (bool, error) {
	q := p.getQuerier(ctx)
	var exists bool
	err := q.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM boolean_feature_flags WHERE tenant_uuid = @tenant_uuid AND flag_name = @flag_name AND deleted_at IS NULL)",
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"flag_name":   flagName,
		}).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check if feature flag %s exists: %w", flagName, err)
	}
	return exists, nil
}

func (p *PGXStore) GetAllFeatureFlags(ctx context.Context) (map[string]bool, error) {
	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx,
		"SELECT flag_name, flag_value FROM boolean_feature_flags WHERE tenant_uuid = @tenant_uuid AND deleted_at IS NULL",
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		})
	if err != nil {
		return nil, fmt.Errorf("failed to query feature flags: %w", err)
	}
	defer rows.Close()

	flags := make(map[string]bool)
	for rows.Next() {
		var name string
		var value bool
		if err := rows.Scan(&name, &value); err != nil {
			return nil, fmt.Errorf("failed to scan feature flag row: %w", err)
		}
		flags[name] = value
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating feature flags: %w", err)
	}

	return flags, nil
}

func (p *PGXStore) GetAllFeatureFlagsWithDetails(ctx context.Context, args *store.FeatureFlagsWithDetailsArgs) (*store.FeatureFlagsWithDetailsResult, error) {
	// Default pagination
	pageSize := args.PageSize
	if pageSize <= 0 {
		pageSize = 25
	}
	page := args.Page
	if page <= 0 {
		page = 1
	}

	// Build WHERE clause for filters - always exclude deleted flags
	whereConditions := []string{"tenant_uuid = @tenant_uuid", "deleted_at IS NULL"}
	namedArgs := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"page_size":   pageSize,
		"offset":      (page - 1) * pageSize,
	}

	if args.ExactFlagNameFilter != "" {
		whereConditions = append(whereConditions, "flag_name = @exact_flag_name")
		namedArgs["exact_flag_name"] = args.ExactFlagNameFilter
	}
	if args.PartialFlagNameFilter != "" {
		whereConditions = append(whereConditions, "flag_name ~* @partial_flag_name")
		namedArgs["partial_flag_name"] = args.PartialFlagNameFilter
	}

	if args.PartialUpdatedByFilter != "" {
		whereConditions = append(whereConditions, "updated_by ~* @partial_updated_by")
		namedArgs["partial_updated_by"] = args.PartialUpdatedByFilter
	}

	if args.IsSystem != nil {
		whereConditions = append(whereConditions, "is_system = @is_system")
		namedArgs["is_system"] = *args.IsSystem
	}

	// Build the WHERE clause
	whereClause := "WHERE " + strings.Join(whereConditions, " AND ")

	q := p.getQuerier(ctx)

	// First get total count with filters
	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM boolean_feature_flags %s", whereClause)
	var totalCount int
	err := q.QueryRow(ctx, countQuery, namedArgs).Scan(&totalCount)
	if err != nil {
		return nil, fmt.Errorf("failed to get total count: %w", err)
	}

	// Build the main query with pagination (including all fields)
	query := fmt.Sprintf("SELECT id, tenant_uuid, flag_name, flag_value, updated_by, updated_at, deleted_at, deleted_by, is_system, description FROM boolean_feature_flags %s ORDER BY flag_name LIMIT @page_size OFFSET @offset", whereClause)

	rows, err := q.Query(ctx, query, namedArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to query feature flags: %w", err)
	}
	defer rows.Close()

	flags, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[store.FeatureFlag])
	if err != nil {
		return nil, fmt.Errorf("failed to collect feature flags: %w", err)
	}

	return &store.FeatureFlagsWithDetailsResult{Flags: flags, Total: totalCount}, nil
}

func (p *PGXStore) SetFeatureFlag(ctx context.Context, flagName string, enabled bool) error {
	q := p.getQuerier(ctx)
	_, err := q.Exec(ctx,
		"INSERT INTO boolean_feature_flags (tenant_uuid, flag_name, flag_value) VALUES (@tenant_uuid, @flag_name, @enabled) ON CONFLICT (tenant_uuid, flag_name) WHERE deleted_at IS NULL DO UPDATE SET flag_value = EXCLUDED.flag_value, deleted_by = NULL",
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"flag_name":   flagName,
			"enabled":     enabled,
		})
	if err != nil {
		return fmt.Errorf("failed to set feature flag %s: %w", flagName, err)
	}
	return nil
}

func (p *PGXStore) SetFeatureFlagWithUser(ctx context.Context, flagName string, enabled bool, updatedBy string) (*store.FeatureFlag, bool, error) {
	q := p.getQuerier(ctx)
	namedArgs := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"flag_name":   flagName,
		"enabled":     enabled,
		"updated_by":  updatedBy,
	}
	var flag store.FeatureFlag
	err := q.QueryRow(ctx,
		`INSERT INTO boolean_feature_flags (tenant_uuid, flag_name, flag_value, updated_by)
		 VALUES (@tenant_uuid, @flag_name, @enabled, @updated_by)
		 ON CONFLICT (tenant_uuid, flag_name) WHERE deleted_at IS NULL DO UPDATE
			SET flag_value = EXCLUDED.flag_value, updated_by = EXCLUDED.updated_by, deleted_by = NULL
			WHERE boolean_feature_flags.flag_value IS DISTINCT FROM EXCLUDED.flag_value
		 RETURNING id, tenant_uuid, flag_name, flag_value, updated_by, updated_at, deleted_at, deleted_by, is_system, description`,
		namedArgs).Scan(&flag.ID, &flag.TenantUUID, &flag.FlagName, &flag.FlagValue, &flag.UpdatedBy, &flag.UpdatedAt, &flag.DeletedAt, &flag.DeletedBy, &flag.IsSystem, &flag.Description)
	if err == nil {
		return &flag, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("failed to set feature flag %s: %w", flagName, err)
	}

	// No-op branch: an active row already exists with the same value, so the
	// DO UPDATE was skipped and RETURNING produced no rows. Fetch the row so
	// the caller still has it to return.
	err = q.QueryRow(ctx,
		`SELECT id, tenant_uuid, flag_name, flag_value, updated_by, updated_at, deleted_at, deleted_by, is_system, description
		   FROM boolean_feature_flags
		  WHERE tenant_uuid = @tenant_uuid AND flag_name = @flag_name AND deleted_at IS NULL`,
		namedArgs).Scan(&flag.ID, &flag.TenantUUID, &flag.FlagName, &flag.FlagValue, &flag.UpdatedBy, &flag.UpdatedAt, &flag.DeletedAt, &flag.DeletedBy, &flag.IsSystem, &flag.Description)
	if err != nil {
		return nil, false, fmt.Errorf("failed to read unchanged feature flag %s: %w", flagName, err)
	}
	return &flag, false, nil
}

func (p *PGXStore) DeleteFeatureFlag(ctx context.Context, flagName string, deletedBy string) error {
	q := p.getQuerier(ctx)

	var isSystem bool
	err := q.QueryRow(ctx,
		"SELECT is_system FROM boolean_feature_flags WHERE tenant_uuid = @tenant_uuid AND flag_name = @flag_name AND deleted_at IS NULL",
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"flag_name":   flagName,
		}).Scan(&isSystem)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("failed to check feature flag %s: %w", flagName, err)
	}
	if isSystem {
		return store.ErrSystemFlagNotDeletable
	}

	_, err = q.Exec(ctx,
		"UPDATE boolean_feature_flags SET deleted_at = CURRENT_TIMESTAMP, deleted_by = @deleted_by WHERE tenant_uuid = @tenant_uuid AND flag_name = @flag_name AND deleted_at IS NULL",
		pgx.NamedArgs{
			"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
			"flag_name":   flagName,
			"deleted_by":  deletedBy,
		})
	if err != nil {
		return fmt.Errorf("failed to delete feature flag %s: %w", flagName, err)
	}
	// Note: If no rows were affected, the flag either doesn't exist or is already deleted.
	// This is a successful no-op (idempotent operation).
	return nil
}

func (p *PGXStore) SetDependencyStatus(ctx context.Context, dependencyName, clusterID string, isDown bool, failures int, successes int) error {
	q := p.getQuerier(ctx)
	_, err := q.Exec(ctx,
		`INSERT INTO dependency_health (dependency_name, cluster_id, is_down, consecutive_failures, consecutive_successes)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (dependency_name, cluster_id) DO UPDATE SET
           is_down = EXCLUDED.is_down,
           consecutive_failures = EXCLUDED.consecutive_failures,
           consecutive_successes = EXCLUDED.consecutive_successes`,
		dependencyName, clusterID, isDown, failures, successes)
	if err != nil {
		return fmt.Errorf("failed to set dependency status %s/%s: %w", dependencyName, clusterID, err)
	}
	return nil
}

func (p *PGXStore) GetDependencyStatus(ctx context.Context, dependencyName, clusterID string) (bool, int, int, error) {
	q := p.getQuerier(ctx)
	var isDown bool
	var failures, successes int
	err := q.QueryRow(ctx,
		`SELECT is_down, consecutive_failures, consecutive_successes
         FROM dependency_health WHERE dependency_name=$1 AND cluster_id=$2`,
		dependencyName, clusterID,
	).Scan(&isDown, &failures, &successes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, 0, 0, nil
		}
		return false, 0, 0, fmt.Errorf("failed to get dependency status %s/%s: %w", dependencyName, clusterID, err)
	}
	return isDown, failures, successes, nil
}

func (p *PGXStore) ListDependencyHealth(ctx context.Context) ([]store.DependencyHealth, error) {
	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx,
		`SELECT dependency_name, cluster_id, is_down, consecutive_failures, consecutive_successes, last_changed_at
         FROM dependency_health
         ORDER BY dependency_name, cluster_id`)
	if err != nil {
		return nil, fmt.Errorf("failed to query dependency health: %w", err)
	}
	defer rows.Close()

	var results []store.DependencyHealth
	for rows.Next() {
		var dh store.DependencyHealth
		if err := rows.Scan(&dh.DependencyName, &dh.ClusterID, &dh.IsDown,
			&dh.ConsecutiveFailures, &dh.ConsecutiveSuccesses, &dh.LastChangedAt); err != nil {
			return nil, fmt.Errorf("failed to scan dependency health row: %w", err)
		}
		results = append(results, dh)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating dependency health: %w", err)
	}

	return results, nil
}

func (p *PGXStore) ArchiveScriptsByName(ctx context.Context, scriptName string, archivedBy string) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(
		ctx,
		tenant.DefaultTenantUUID,
	)
	return p.withLegacyScriptMutation(ctx, func(txCtx context.Context) error {
		querier := p.getQuerier(txCtx)
		// Direct deletion may archive only this tenant's legacy script versions.
		cmdTag, err := querier.Exec(txCtx, `
			UPDATE scripts
			SET archived_at = now(), archived_by = NULLIF(@archivedBy, '')
			WHERE name = @scriptName
			  AND archived_at IS NULL
			  AND script_release_id IS NULL
			  AND tenant_uuid = @tenant_uuid`,
			pgx.NamedArgs{
				"scriptName":  scriptName,
				"archivedBy":  archivedBy,
				"tenant_uuid": tenantUUID,
			},
		)
		if err != nil {
			return fmt.Errorf("failed to archive script %s: %w", scriptName, err)
		}
		if cmdTag.RowsAffected() == 0 {
			var exists bool
			// Distinguish already-archived legacy versions from a missing script.
			err := querier.QueryRow(txCtx, `
				SELECT true
				FROM scripts
				WHERE name = @scriptName
				  AND script_release_id IS NULL
				  AND tenant_uuid = @tenant_uuid
				LIMIT 1`,
				pgx.NamedArgs{
					"scriptName":  scriptName,
					"tenant_uuid": tenantUUID,
				},
			).Scan(&exists)
			if errors.Is(err, pgx.ErrNoRows) || !exists {
				return store.ErrRowNotFound
			}
			if err != nil {
				return fmt.Errorf("check archived script %s: %w", scriptName, err)
			}
		}

		args := pgx.NamedArgs{"scriptName": scriptName, "tenant_uuid": tenantUUID}
		// Archival does not fire the traffic policy's ON DELETE cascade.
		if _, err := querier.Exec(txCtx,
			"DELETE FROM script_versions_config WHERE script_name = @scriptName AND tenant_uuid = @tenant_uuid",
			args,
		); err != nil {
			return fmt.Errorf("clean up traffic policies for script %s: %w", scriptName, err)
		}
		// Remove this tenant's circuit-breaker history after archiving the script.
		if _, err := querier.Exec(txCtx,
			"DELETE FROM circuit_breaker_events WHERE script_name = @scriptName AND tenant_uuid = @tenant_uuid",
			args,
		); err != nil {
			return fmt.Errorf("clean up circuit breaker events for script %s: %w", scriptName, err)
		}
		// Remove this tenant's circuit-breaker settings after archiving the script.
		if _, err := querier.Exec(txCtx,
			"DELETE FROM circuit_breakers WHERE script_name = @scriptName AND tenant_uuid = @tenant_uuid",
			args,
		); err != nil {
			return fmt.Errorf("clean up circuit breakers for script %s: %w", scriptName, err)
		}
		// Remove this tenant's workflow settings after archiving the script.
		if _, err := querier.Exec(txCtx,
			"DELETE FROM workflows WHERE script_name = @scriptName AND tenant_uuid = @tenant_uuid",
			args,
		); err != nil {
			return fmt.Errorf("clean up workflows for script %s: %w", scriptName, err)
		}
		return nil
	})
}

func (p *PGXStore) GetScriptDeletionSummary(ctx context.Context, scriptName string) (*store.ScriptDeletionSummary, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	args := pgx.NamedArgs{"scriptName": scriptName, "tenant_uuid": tenantUUID}

	type deletionSummaryRow struct {
		WorkflowName *string `db:"workflow_name"`
		Disabled     bool    `db:"disabled"`
	}
	rows, err := q.Query(ctx, `
		SELECT workflow.workflow_name, workflow.disabled_at IS NOT NULL AS disabled
		FROM tenant_visible_scripts script
		LEFT JOIN workflows workflow
		  ON workflow.script_name = script.name
		 AND workflow.tenant_uuid = script.tenant_uuid
		WHERE script.name = @scriptName
		  AND script.tenant_uuid = @tenant_uuid
		ORDER BY workflow.workflow_name`, args)
	if err != nil {
		return nil, fmt.Errorf("query script deletion summary: %w", err)
	}
	summaryRows, err := pgx.CollectRows(rows, pgx.RowToStructByName[deletionSummaryRow])
	if err != nil {
		return nil, fmt.Errorf("collect script deletion summary: %w", err)
	}
	if len(summaryRows) == 0 {
		return nil, store.ErrRowNotFound
	}

	workflows := make([]store.ScriptDeletionWorkflow, 0, len(summaryRows))
	for _, row := range summaryRows {
		if row.WorkflowName == nil {
			continue
		}
		workflows = append(workflows, store.ScriptDeletionWorkflow{
			WorkflowName: *row.WorkflowName,
			Disabled:     row.Disabled,
		})
	}

	return &store.ScriptDeletionSummary{
		Workflows: workflows,
	}, nil
}

func (p *PGXStore) Pool() *pgxpool.Pool {
	return p.p
}

func (p *PGXStore) GetLatestEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return p.readEntrypoints(ctx, entrypointType, bestEffort)
}

type entrypointRead int

const (
	bestEffort entrypointRead = iota
	scheduleDeclarations
	unindexedLegacyScripts
)

func (p *PGXStore) scriptGeneration(ctx context.Context) (int64, error) {
	var generation int64
	err := p.getQuerier(ctx).QueryRow(ctx, `
		SELECT script_generation FROM tenants
		WHERE uuid = @tenant_uuid AND deleted_at IS NULL`,
		pgx.NamedArgs{"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)},
	).Scan(&generation)
	return generation, err
}

// ScheduleEntrypoints fails the whole read if a declaration cannot be loaded.
// Capture the generation first so any concurrent edit invalidates cleanup.
func (p *PGXStore) ScheduleEntrypoints(ctx context.Context, et scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, int64, error) {
	generation, err := p.scriptGeneration(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("read script generation: %w", err)
	}
	entries, err := p.readEntrypoints(ctx, et, scheduleDeclarations)
	return entries, generation, err
}

// CheckScheduleCleanup runs only when there are stale schedules. Legacy uploads
// publish scripts before their entrypoint markers. Check the unindexed source
// for declarations in that window. Bundle releases publish both atomically.
func (p *PGXStore) CheckScheduleCleanup(ctx context.Context, et scriptrt.EntrypointType, generation int64) error {
	entries, err := p.readEntrypoints(ctx, et, unindexedLegacyScripts)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("script %q has unpublished %s entrypoints", entries[0].ScriptName(), et)
	}
	current, err := p.scriptGeneration(ctx)
	if err != nil {
		return fmt.Errorf("read script generation: %w", err)
	}
	if current != generation {
		return fmt.Errorf("script generation changed from %d to %d", generation, current)
	}
	return nil
}

func (p *PGXStore) readEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType, mode entrypointRead) ([]*scriptrt.Entrypoint, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	// Return entrypoints only from scripts in the tenant's active set.
	rows, err := q.Query(
		ctx,
		`SELECT
			visible.id, visible.created_at, visible.name, visible.contents,
			visible.contents_sha256, visible.tags, visible.archived_at,
			COALESCE(visible.created_by, '') AS created_by,
			COALESCE(visible.archived_by, '') AS archived_by,
			visible.tenant_uuid
		FROM tenant_visible_scripts visible
		LEFT JOIN entrypoints_table ep
			ON ep.script_id = visible.id AND ep.entrypoint_type = @entrypointType
		WHERE visible.tenant_uuid = @tenant_uuid
		  AND ((NOT @unindexed AND ep.script_id IS NOT NULL)
		    OR (@unindexed AND visible.script_release_id IS NULL AND ep.script_id IS NULL))`,
		pgx.NamedArgs{"entrypointType": entrypointType, "tenant_uuid": tenantUUID, "unindexed": mode == unindexedLegacyScripts},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to start query from DB: %w", err)
	}

	scripts, err := pgx.CollectRows(rows, pgx.RowToStructByName[scriptrt.Script])
	if err != nil {
		return nil, fmt.Errorf("failed to collect row(s) from DB: %w", err)
	}

	rt, err := p.runtimeForTenant(ctx, tenantUUID.String())
	if err != nil {
		return nil, fmt.Errorf("failed to resolve runtime: %w", err)
	}

	entrypoints := make([]*scriptrt.Entrypoint, 0)
	var opts []scriptrt.SessionOption
	if mode != bestEffort {
		opts = append(opts, scriptrt.WithMetadataValidationSession())
	}
	for _, script := range scripts {
		s, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, rt, p, &script, opts...)
		if err != nil {
			if mode != bestEffort {
				return nil, fmt.Errorf("load script %q: %w", script.Name, err)
			}
			p.logger.Error("failed to load script", slog.String("script_name", script.Name), slog.Any("error", err))
			continue
		}

		entries, err := s.GetEntrypoints()
		if err != nil {
			if mode != bestEffort {
				return nil, fmt.Errorf("get entrypoints for %q: %w", script.Name, err)
			}
			p.logger.Error("failed to get entrypoints", slog.String("script_name", script.Name), slog.Any("error", err))
			continue
		}

		before := len(entrypoints)
		for _, e := range entries {
			if e.Type() == entrypointType {
				entrypoints = append(entrypoints, e)
			}
		}
		if mode == scheduleDeclarations && len(entrypoints) == before {
			return nil, fmt.Errorf("script %q did not declare its indexed %s entrypoints", script.Name, entrypointType)
		}
	}

	return entrypoints, nil
}

func (p *PGXStore) GetAllEntrypoints(ctx context.Context) ([]*store.Entrypoint, error) {
	return p.getVisibleEntrypoints(ctx, nil)
}

func (p *PGXStore) GetEntrypoints(ctx context.Context, entrypointType scriptrt.EntrypointType) ([]*store.Entrypoint, error) {
	return p.getVisibleEntrypoints(ctx, &entrypointType)
}

func (p *PGXStore) getVisibleEntrypoints(
	ctx context.Context,
	entrypointType *scriptrt.EntrypointType,
) ([]*store.Entrypoint, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	// Return entrypoints only from scripts in the tenant's active set.
	rows, err := q.Query(
		ctx,
		`SELECT
			visible.id, visible.created_at, visible.name, visible.contents,
			visible.contents_sha256, visible.tags, visible.archived_at,
			COALESCE(visible.created_by, '') AS created_by,
			COALESCE(visible.archived_by, '') AS archived_by,
			visible.tenant_uuid
		FROM tenant_visible_scripts visible
		WHERE visible.tenant_uuid = @tenant_uuid
		  AND EXISTS (
			SELECT 1
			FROM entrypoints_table entrypoint
			WHERE entrypoint.script_id = visible.id
			  AND (@entrypoint_type::text IS NULL OR entrypoint.entrypoint_type = @entrypoint_type)
		  )`,
		pgx.NamedArgs{
			"entrypoint_type": entrypointType,
			"tenant_uuid":     tenantUUID,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to start query from DB: %w", err)
	}

	scripts, err := pgx.CollectRows(rows, pgx.RowToStructByName[scriptrt.Script])
	if err != nil {
		return nil, fmt.Errorf("failed to collect row(s) from DB: %w", err)
	}

	rt, err := p.runtimeForTenant(ctx, tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String())
	if err != nil {
		return nil, fmt.Errorf("failed to resolve runtime: %w", err)
	}

	entrypoints := make([]*store.Entrypoint, 0)

	for _, script := range scripts {
		s, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, rt, p, &script)
		if err != nil {
			p.logger.Error("failed to load script", slog.String("script_name", script.Name), slog.Any("error", err))
			continue
		}

		entries, err := s.GetEntrypoints()
		if err != nil {
			p.logger.Error("failed to get entrypoints", slog.String("script_name", script.Name), slog.Any("error", err))
			continue
		}

		for _, e := range entries {
			if entrypointType == nil || e.Type() == *entrypointType {
				entrypoints = append(entrypoints, &store.Entrypoint{
					Name:   e.Name(),
					Type:   e.Type(),
					Script: &script,
				})
			}
		}
	}

	return entrypoints, nil
}

func (p *PGXStore) GetEntrypointsByScriptID(ctx context.Context, scriptID uuid.UUID, entrypointType scriptrt.EntrypointType) ([]*store.Entrypoint, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx, `
		SELECT s.id, s.created_at, s.name, s.contents, s.contents_sha256, s.tags, s.archived_at,
			COALESCE(s.created_by, '') AS created_by,
			COALESCE(s.archived_by, '') AS archived_by,
			s.tenant_uuid
		FROM scripts s
		INNER JOIN entrypoints_table e ON e.script_id = s.id AND e.entrypoint_type = @entrypointType
		WHERE s.id = @scriptID AND s.archived_at IS NULL AND s.tenant_uuid = @tenant_uuid`,
		pgx.NamedArgs{"scriptID": scriptID, "entrypointType": entrypointType, "tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to start query from DB: %w", err)
	}

	scripts, err := pgx.CollectRows(rows, pgx.RowToStructByName[scriptrt.Script])
	if err != nil {
		return nil, fmt.Errorf("failed to collect row(s) from DB: %w", err)
	}

	rt, err := p.runtimeForTenant(ctx, tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String())
	if err != nil {
		return nil, fmt.Errorf("failed to resolve runtime: %w", err)
	}

	entrypoints := make([]*store.Entrypoint, 0)

	for _, script := range scripts {
		s, err := scriptrt.LoadScriptWithPinnedDependencies(ctx, rt, p, &script)
		if err != nil {
			p.logger.Error("failed to load script", slog.String("script_name", script.Name), slog.Any("error", err))
			continue
		}

		entries, err := s.GetEntrypoints()
		if err != nil {
			p.logger.Error("failed to get entrypoints", slog.String("script_name", script.Name), slog.Any("error", err))
			continue
		}

		for _, e := range entries {
			if e.Type() == entrypointType {
				entrypoints = append(entrypoints, &store.Entrypoint{
					Name:   e.Name(),
					Type:   e.Type(),
					Script: &script,
				})
			}
		}
	}

	return entrypoints, nil
}

func (p *PGXStore) AddOrUpdateEntrypoint(ctx context.Context, e *scriptrt.Entrypoint) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(
		ctx,
		tenant.DefaultTenantUUID,
	)
	return p.withLegacyScriptMutation(ctx, func(txCtx context.Context) error {
		// Target only a legacy script in this tenant; keep repeated writes successful.
		tag, err := p.getQuerier(txCtx).Exec(
			txCtx,
			`INSERT INTO entrypoints_table (entrypoint_type, script_id)
			 SELECT @entrypointType, id
			 FROM scripts
			 WHERE id = @scriptID
			   AND tenant_uuid = @tenant_uuid
			   AND script_release_id IS NULL
			 ON CONFLICT (entrypoint_type, script_id) DO UPDATE
			 SET entrypoint_type = EXCLUDED.entrypoint_type`,
			pgx.NamedArgs{
				"entrypointType": e.Type(),
				"scriptID":       e.ScriptID(),
				"tenant_uuid":    tenantUUID,
			},
		)
		if err != nil {
			return fmt.Errorf("add entrypoint: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return store.ErrRowNotFound
		}
		return nil
	})
}

func (p *PGXStore) CheckIncrementAndTripCircuitBreaker(ctx context.Context, scriptName, workflowName string) (shouldReject, wasTripped bool, err error) {
	tx, err := p.p.Begin(ctx)
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback(ctx)

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	tenantStr := tenantUUID.String()

	_, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || ':' || $2 || ':' || COALESCE($3, '')))`, scriptName, workflowName, tenantStr)
	if err != nil {
		return false, false, fmt.Errorf("failed to acquire circuit breaker lock: %w", err)
	}

	args := pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	}

	var threshold *int
	var intervalNanos *int64
	var workflowAutoReset bool
	query := `SELECT circuit_breaker_threshold, circuit_breaker_interval_ns, circuit_breaker_auto_reset FROM workflows WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`
	err = tx.QueryRow(ctx, query, args).Scan(&threshold, &intervalNanos, &workflowAutoReset)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			p.logger.Info("no workflow found", "script_name", scriptName, "workflow_name", workflowName)
			return false, false, nil
		}
		return false, false, err
	}

	// If no circuit breaker configured, allow the request
	if threshold == nil || intervalNanos == nil {
		return false, false, nil
	}

	// Get current breaker state from circuit_breakers table
	var state string
	var generation int
	var trippedAt *time.Time
	circuitQuery := `SELECT state, generation, tripped_at FROM circuit_breakers WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`
	err = tx.QueryRow(ctx, circuitQuery, args).Scan(&state, &generation, &trippedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_, err = tx.Exec(ctx, `INSERT INTO circuit_breakers (script_name, workflow_name, state, generation, tenant_uuid) VALUES (@scriptName, @workflowName, @state, @generation, @tenant_uuid)`,
				pgx.NamedArgs{
					"scriptName":   scriptName,
					"workflowName": workflowName,
					"state":        store.CircuitBreakerStateClosed,
					"generation":   1,
					"tenant_uuid":  tenantUUID,
				})
			if err != nil {
				return false, false, err
			}
			state = string(store.CircuitBreakerStateClosed)
			generation = 1
		} else {
			return false, false, err
		}
	}

	wasTripped = state == string(store.CircuitBreakerStateTripped)
	interval := time.Duration(*intervalNanos)
	now := time.Now()

	// Check if breaker is tripped and should auto-reset, using the workflow's auto_reset setting
	if wasTripped {
		// Use workflowAutoReset (from workflow config) instead of circuit breaker record's auto_reset
		if (trippedAt != nil && now.Sub(*trippedAt) > interval) && workflowAutoReset {
			// Auto-reset
			_, err = tx.Exec(ctx, `UPDATE circuit_breakers SET state = @state, generation = generation + 1, tripped_at = NULL WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`,
				pgx.NamedArgs{"state": store.CircuitBreakerStateClosed, "scriptName": scriptName, "workflowName": workflowName, "tenant_uuid": tenantUUID})
			if err != nil {
				return false, false, err
			}
			_, err = tx.Exec(ctx, `DELETE FROM circuit_breaker_events WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`, args)
			if err != nil {
				return false, false, err
			}
		} else {
			return true, wasTripped, tx.Commit(ctx)
		}
	}

	// Count current events in the interval
	var count int
	since := now.Add(-interval)
	err = tx.QueryRow(ctx, `SELECT COUNT(*) FROM circuit_breaker_events WHERE script_name = @scriptName AND workflow_name = @workflowName AND created_at >= @since AND tenant_uuid = @tenant_uuid`,
		pgx.NamedArgs{"scriptName": scriptName, "workflowName": workflowName, "since": since, "tenant_uuid": tenantUUID}).Scan(&count)
	if err != nil {
		return false, false, err
	}

	// Check if adding this event would reach the threshold
	// allow threshold events, trip on the threshold+1th event
	if count >= *threshold {
		// Trip the breaker and reject this request
		_, err = tx.Exec(ctx, `UPDATE circuit_breakers SET state = @state, tripped_at = NOW() WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`,
			pgx.NamedArgs{"state": store.CircuitBreakerStateTripped, "scriptName": scriptName, "workflowName": workflowName, "tenant_uuid": tenantUUID})
		if err != nil {
			return false, false, err
		}
		return true, wasTripped, tx.Commit(ctx)
	}

	// Record the event and allow the request
	_, err = tx.Exec(ctx, `INSERT INTO circuit_breaker_events (script_name, workflow_name, tenant_uuid) VALUES (@scriptName, @workflowName, @tenant_uuid)`,
		args)
	if err != nil {
		return false, false, err
	}

	// Update last event time
	_, err = tx.Exec(ctx, `UPDATE circuit_breakers SET last_event_at = NOW() WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`, args)
	if err != nil {
		return false, false, err
	}

	return false, wasTripped, tx.Commit(ctx)
}

func (p *PGXStore) ResetCircuitBreaker(ctx context.Context, scriptName, workflowName string) error {
	tx, err := p.p.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	tenantStr := tenantUUID.String()

	_, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || ':' || $2 || ':' || COALESCE($3, '')))`, scriptName, workflowName, tenantStr)
	if err != nil {
		return fmt.Errorf("failed to acquire circuit breaker lock: %w", err)
	}

	args := pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	}

	var exists bool
	err = tx.QueryRow(ctx, `SELECT true FROM circuit_breakers WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`, args).Scan(&exists)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrRowNotFound
		}
		return err
	}

	_, err = tx.Exec(ctx, `UPDATE circuit_breakers SET state = @state, generation = generation + 1, tripped_at = NULL WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`,
		pgx.NamedArgs{"state": store.CircuitBreakerStateClosed, "scriptName": scriptName, "workflowName": workflowName, "tenant_uuid": tenantUUID})
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `DELETE FROM circuit_breaker_events WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`, args)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (p *PGXStore) GetCircuitBreakerInfo(ctx context.Context, scriptName, workflowName string) (*store.CircuitBreakerInfo, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		WITH event_count AS (
			SELECT COUNT(*) as count
			FROM circuit_breaker_events
			WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid
		),
		latest_scripts AS (
			SELECT DISTINCT ON (name)
				id, created_at, name, contents, contents_sha256, tags, archived_at,
				COALESCE(created_by, '') AS created_by,
				COALESCE(archived_by, '') AS archived_by
			FROM scripts
			WHERE archived_at IS NULL AND tenant_uuid = @tenant_uuid
			ORDER BY name, created_at DESC
		)
		SELECT
			w.circuit_breaker_threshold, w.circuit_breaker_interval_ns, w.circuit_breaker_auto_reset,
			COALESCE(cb.state, 'CLOSED') as state,
			COALESCE(cb.generation, 1) as generation,
			cb.tripped_at, cb.last_event_at,
			COALESCE(ec.count, 0) as count
		FROM workflows w
		JOIN latest_scripts s ON w.script_name = s.name
		LEFT JOIN circuit_breakers cb ON w.script_name = cb.script_name AND w.workflow_name = cb.workflow_name AND cb.tenant_uuid = @tenant_uuid
		CROSS JOIN event_count ec
		WHERE w.script_name = @scriptName AND w.workflow_name = @workflowName AND w.tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	args := pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	}
	row := q.QueryRow(ctx, query, args)

	var info store.CircuitBreakerInfo
	var threshold *int
	var intervalNanos *int64
	var autoReset bool
	var state string
	var generation int

	err := row.Scan(&threshold, &intervalNanos, &autoReset, &state, &generation, &info.TrippedAt, &info.LastEventAt, &info.Count)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrRowNotFound
		}
		return nil, err
	}

	info.ScriptName = scriptName
	info.WorkflowName = workflowName
	info.State = store.CircuitBreakerState(state)
	info.Generation = generation
	info.AutoReset = autoReset // Always use workflow config's auto_reset

	if threshold != nil {
		info.Threshold = *threshold
	}
	if intervalNanos != nil {
		info.Interval = time.Duration(*intervalNanos)
	}

	return &info, nil
}

func (p *PGXStore) GetAllCircuitBreakers(ctx context.Context) ([]store.CircuitBreakerInfo, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		SELECT
			w.script_name, w.workflow_name,
			w.circuit_breaker_threshold, w.circuit_breaker_interval_ns, w.circuit_breaker_auto_reset,
			COALESCE(cb.state, 'CLOSED') as state,
			COALESCE(cb.generation, 1) as generation,
			cb.tripped_at, cb.last_event_at,
			COALESCE(ec.count, 0) as count
		FROM workflows w
		LEFT JOIN circuit_breakers cb ON w.script_name = cb.script_name AND w.workflow_name = cb.workflow_name AND cb.tenant_uuid = @tenant_uuid
		LEFT JOIN LATERAL (
			SELECT COUNT(*) as count
			FROM circuit_breaker_events
			WHERE script_name = w.script_name AND workflow_name = w.workflow_name AND tenant_uuid = @tenant_uuid
		) ec ON true
		WHERE w.circuit_breaker_threshold IS NOT NULL AND w.circuit_breaker_interval_ns IS NOT NULL AND w.tenant_uuid = @tenant_uuid
		ORDER BY w.script_name, w.workflow_name`

	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cbs []store.CircuitBreakerInfo
	for rows.Next() {
		var info store.CircuitBreakerInfo
		var threshold *int
		var intervalNanos *int64
		var autoReset bool
		var state string

		err := rows.Scan(&info.ScriptName, &info.WorkflowName, &threshold, &intervalNanos, &autoReset, &state, &info.Generation, &info.TrippedAt, &info.LastEventAt, &info.Count)
		if err != nil {
			return nil, err
		}

		info.State = store.CircuitBreakerState(state)
		if threshold != nil {
			info.Threshold = *threshold
		}
		if intervalNanos != nil {
			info.Interval = time.Duration(*intervalNanos)
		}
		info.AutoReset = autoReset // Always use workflow config's auto_reset

		cbs = append(cbs, info)
	}
	return cbs, nil
}

func (p *PGXStore) UpsertWorkflow(
	ctx context.Context,
	scriptName, workflowName string,
	maxConcurrency *int,
) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// Block legacy workflow writes when an active script bundle release owns the tenant's catalog.
	return p.withLegacyScriptMutation(ctx, func(txCtx context.Context) error {
		return upsertWorkflow(
			txCtx,
			p.getQuerier(txCtx),
			tenantUUID,
			scriptName,
			workflowName,
			maxConcurrency,
		)
	})
}

func upsertWorkflow(
	ctx context.Context,
	querier Querier,
	tenantUUID uuid.UUID,
	scriptName, workflowName string,
	maxConcurrency *int,
) error {
	_, err := querier.Exec(ctx, `
		INSERT INTO workflows (script_name, workflow_name, max_concurrency, tenant_uuid)
		VALUES (@scriptName, @workflowName, @maxConcurrency, @tenant_uuid)
		ON CONFLICT (script_name, workflow_name, tenant_uuid) DO UPDATE SET
			max_concurrency = EXCLUDED.max_concurrency,
			updated_at = NOW()`,
		pgx.NamedArgs{
			"scriptName":     scriptName,
			"workflowName":   workflowName,
			"maxConcurrency": maxConcurrency,
			"tenant_uuid":    tenantUUID,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to upsert workflow %s/%s: %w", scriptName, workflowName, err)
	}
	return nil
}

func (p *PGXStore) SyncWorkflowsForScript(
	ctx context.Context,
	scriptID uuid.UUID,
	workflows []store.WorkflowRegistration,
) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Legacy script catalog updates must not overwrite release-managed workflow state.
	return p.withLegacyScriptMutation(ctx, func(txCtx context.Context) error {
		querier := p.getQuerier(txCtx)
		var scriptName string
		err := querier.QueryRow(txCtx, `
			SELECT name
			FROM tenant_visible_scripts
			WHERE id = @scriptID
			  AND tenant_uuid = @tenant_uuid`,
			pgx.NamedArgs{
				"scriptID":    scriptID,
				"tenant_uuid": tenantUUID,
			},
		).Scan(&scriptName)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("resolve active script %s: %w", scriptID, err)
		}

		workflowNames := make([]string, 0, len(workflows))
		for _, workflow := range workflows {
			if err := upsertWorkflow(
				txCtx,
				querier,
				tenantUUID,
				scriptName,
				workflow.WorkflowName,
				&workflow.MaxConcurrency,
			); err != nil {
				return err
			}
			workflowNames = append(workflowNames, workflow.WorkflowName)
		}

		args := pgx.NamedArgs{
			"scriptName":    scriptName,
			"tenant_uuid":   tenantUUID,
			"workflowNames": workflowNames,
		}
		if _, err := querier.Exec(txCtx, `
			DELETE FROM circuit_breaker_events
			WHERE script_name = @scriptName
			  AND tenant_uuid = @tenant_uuid
			  AND NOT (workflow_name = ANY(@workflowNames::text[]))`, args); err != nil {
			return fmt.Errorf("clean up stale circuit breaker events for script %s: %w", scriptName, err)
		}
		if _, err := querier.Exec(txCtx, `
			DELETE FROM circuit_breakers
			WHERE script_name = @scriptName
			  AND tenant_uuid = @tenant_uuid
			  AND NOT (workflow_name = ANY(@workflowNames::text[]))`, args); err != nil {
			return fmt.Errorf("clean up stale circuit breakers for script %s: %w", scriptName, err)
		}
		if _, err := querier.Exec(txCtx, `
			DELETE FROM workflows
			WHERE script_name = @scriptName
			  AND tenant_uuid = @tenant_uuid
			  AND NOT (workflow_name = ANY(@workflowNames::text[]))`, args); err != nil {
			return fmt.Errorf("clean up stale workflows for script %s: %w", scriptName, err)
		}
		return nil
	})
}

func (p *PGXStore) EnableWorkflow(ctx context.Context, scriptName, workflowName string) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `UPDATE workflows SET disabled_at = NULL, updated_at = NOW() WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	cmdTag, err := q.Exec(ctx, query, pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	})
	if err != nil {
		return fmt.Errorf("failed to enable workflow %s/%s: %w", scriptName, workflowName, err)
	}

	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}

	return nil
}

func (p *PGXStore) DisableWorkflow(ctx context.Context, scriptName, workflowName string) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `UPDATE workflows SET disabled_at = NOW(), updated_at = NOW() WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	cmdTag, err := q.Exec(ctx, query, pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	})
	if err != nil {
		return fmt.Errorf("failed to disable workflow %s/%s: %w", scriptName, workflowName, err)
	}

	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}

	return nil
}

func (p *PGXStore) SetWorkflowPauseOnMaintenance(ctx context.Context, scriptName, workflowName string, pause bool) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `UPDATE workflows SET pause_on_maintenance = @pause, updated_at = NOW() WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	cmdTag, err := q.Exec(ctx, query, pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"pause":        pause,
		"tenant_uuid":  tenantUUID,
	})
	if err != nil {
		return fmt.Errorf("failed to set pause_on_maintenance for %s/%s: %w", scriptName, workflowName, err)
	}
	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}
	return nil
}

func (p *PGXStore) BulkDisableWorkflowsForMaintenance(ctx context.Context) ([]store.WorkflowKey, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Maintenance fully owns all pause_on_maintenance workflows regardless of their
	// current disabled_at state. COALESCE preserves an existing disabled_at timestamp
	// so that the value does not reset for workflows that were already manually disabled.
	// maintenance_disabled_at IS NULL guard prevents double-pausing.
	query := `UPDATE workflows SET disabled_at = COALESCE(disabled_at, NOW()), maintenance_disabled_at = NOW(), updated_at = NOW() WHERE pause_on_maintenance = true AND maintenance_disabled_at IS NULL AND tenant_uuid = @tenant_uuid RETURNING script_name, workflow_name`
	rows, err := p.getQuerier(ctx).Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to bulk disable workflows for maintenance: %w", err)
	}
	defer rows.Close()
	var keys []store.WorkflowKey
	for rows.Next() {
		var k store.WorkflowKey
		if err := rows.Scan(&k.ScriptName, &k.WorkflowName); err != nil {
			return nil, fmt.Errorf("failed to scan workflow key: %w", err)
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

func (p *PGXStore) BulkEnableWorkflowsForMaintenance(ctx context.Context) ([]store.WorkflowKey, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Only re-enable workflows that maintenance disabled (maintenance_disabled_at IS NOT NULL).
	// Workflows that were already manually disabled before maintenance are left untouched.
	query := `UPDATE workflows SET disabled_at = NULL, maintenance_disabled_at = NULL, updated_at = NOW() WHERE pause_on_maintenance = true AND maintenance_disabled_at IS NOT NULL AND tenant_uuid = @tenant_uuid RETURNING script_name, workflow_name`
	rows, err := p.getQuerier(ctx).Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to bulk enable workflows for maintenance: %w", err)
	}
	defer rows.Close()
	var keys []store.WorkflowKey
	for rows.Next() {
		var k store.WorkflowKey
		if err := rows.Scan(&k.ScriptName, &k.WorkflowName); err != nil {
			return nil, fmt.Errorf("failed to scan workflow key: %w", err)
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

func (p *PGXStore) GetPauseOnMaintenanceWorkflows(ctx context.Context) ([]store.MaintenanceWorkflowRow, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `SELECT script_name, workflow_name, disabled_at, maintenance_disabled_at
		FROM workflows
		WHERE pause_on_maintenance = true AND tenant_uuid = @tenant_uuid
		ORDER BY script_name, workflow_name`
	rows, err := p.getQuerier(ctx).Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query pause-on-maintenance workflows: %w", err)
	}
	defer rows.Close()
	var workflows []store.MaintenanceWorkflowRow
	for rows.Next() {
		var w store.MaintenanceWorkflowRow
		if err := rows.Scan(&w.ScriptName, &w.WorkflowName, &w.DisabledAt, &w.MaintenanceDisabledAt); err != nil {
			return nil, fmt.Errorf("failed to scan workflow: %w", err)
		}
		workflows = append(workflows, w)
	}
	return workflows, rows.Err()
}

func (p *PGXStore) GetWorkflows(ctx context.Context) ([]*store.Workflow, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Return workflows only when their script is in the tenant's active set.
	query := `
		SELECT w.script_name, w.workflow_name, w.disabled_at, w.maintenance_disabled_at, w.circuit_breaker_threshold, w.circuit_breaker_interval_ns, w.circuit_breaker_auto_reset, w.max_concurrency, w.pause_on_maintenance, w.created_at, w.updated_at
		FROM workflows w
		JOIN tenant_visible_scripts visible
		  ON visible.tenant_uuid = w.tenant_uuid
		 AND visible.name = w.script_name
		WHERE w.tenant_uuid = @tenant_uuid
		ORDER BY w.script_name, w.workflow_name`
	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("failed to query workflows: %w", err)
	}
	defer rows.Close()

	var workflows []*store.Workflow
	for rows.Next() {
		var w store.Workflow
		var intervalNanos *int64
		err := rows.Scan(&w.ScriptName, &w.WorkflowName, &w.DisabledAt, &w.MaintenanceDisabledAt, &w.CircuitBreakerThreshold, &intervalNanos, &w.CircuitBreakerAutoReset, &w.MaxConcurrency, &w.PauseOnMaintenance, &w.CreatedAt, &w.UpdatedAt)
		if err != nil {
			return nil, fmt.Errorf("failed to scan workflow: %w", err)
		}

		if intervalNanos != nil {
			interval := time.Duration(*intervalNanos)
			w.CircuitBreakerInterval = &interval
		}

		workflows = append(workflows, &w)
	}
	return workflows, nil
}

func (p *PGXStore) GetWorkflow(ctx context.Context, scriptName, workflowName string) (*store.Workflow, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Return the workflow only when its script is in the tenant's active set.
	query := `
		SELECT w.script_name, w.workflow_name, w.disabled_at, w.maintenance_disabled_at, w.circuit_breaker_threshold, w.circuit_breaker_interval_ns, w.circuit_breaker_auto_reset, w.max_concurrency, w.pause_on_maintenance, w.created_at, w.updated_at
		FROM workflows w
		JOIN tenant_visible_scripts visible
		  ON visible.tenant_uuid = w.tenant_uuid
		 AND visible.name = w.script_name
		WHERE w.script_name = @scriptName
		  AND w.workflow_name = @workflowName
		  AND w.tenant_uuid = @tenant_uuid`
	q := p.getQuerier(ctx)
	row := q.QueryRow(ctx, query, pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	})

	var w store.Workflow
	var intervalNanos *int64
	err := row.Scan(&w.ScriptName, &w.WorkflowName, &w.DisabledAt, &w.MaintenanceDisabledAt, &w.CircuitBreakerThreshold, &intervalNanos, &w.CircuitBreakerAutoReset, &w.MaxConcurrency, &w.PauseOnMaintenance, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrRowNotFound
		}
		return nil, fmt.Errorf("failed to scan workflow: %w", err)
	}

	if intervalNanos != nil {
		interval := time.Duration(*intervalNanos)
		w.CircuitBreakerInterval = &interval
	}

	return &w, nil
}

func (p *PGXStore) UpdateCircuitBreakerConfig(ctx context.Context, scriptName, workflowName string, threshold *int, interval *time.Duration, autoReset bool) error {
	var intervalNanos *int64
	if interval != nil {
		nanos := int64(*interval)
		intervalNanos = &nanos
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		UPDATE workflows
		SET circuit_breaker_threshold = @threshold,
		    circuit_breaker_interval_ns = @intervalNanos,
		    circuit_breaker_auto_reset = @autoReset,
		    updated_at = NOW()
		WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	cmdTag, err := q.Exec(ctx, query, pgx.NamedArgs{
		"scriptName":    scriptName,
		"workflowName":  workflowName,
		"threshold":     threshold,
		"intervalNanos": intervalNanos,
		"autoReset":     autoReset,
		"tenant_uuid":   tenantUUID,
	})
	if err != nil {
		return fmt.Errorf("failed to update circuit breaker config for workflow %s/%s: %w", scriptName, workflowName, err)
	}

	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}

	return nil
}

func (p *PGXStore) RemoveCircuitBreakerConfig(ctx context.Context, scriptName, workflowName string) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		UPDATE workflows
		SET circuit_breaker_threshold = NULL,
		    circuit_breaker_interval_ns = NULL,
		    circuit_breaker_auto_reset = TRUE,
		    updated_at = NOW()
		WHERE script_name = @scriptName AND workflow_name = @workflowName AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	cmdTag, err := q.Exec(ctx, query, pgx.NamedArgs{
		"scriptName":   scriptName,
		"workflowName": workflowName,
		"tenant_uuid":  tenantUUID,
	})
	if err != nil {
		return fmt.Errorf("failed to remove circuit breaker config for workflow %s/%s: %w", scriptName, workflowName, err)
	}

	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}

	return nil
}

// InsertWorkflowRun inserts a new workflow run record at workflow start
// On conflict (race condition), does nothing and returns existing ID
func (p *PGXStore) InsertWorkflowRun(ctx context.Context, workflowID, runID string, scriptName string, executionMetadata json.RawMessage, startedAt time.Time, previousRunID *string, skipIndexing bool) (int64, error) {
	// Use INDEXING_SKIPPED status for workflows that opt out of indexing
	status := "RUNNING"
	if skipIndexing {
		status = "INDEXING_SKIPPED"
	}

	query := `
		INSERT INTO script_workflow_runs (
			workflow_id, run_id, script_name, execution_metadata, started_at,
			status, indexed_by_version, previous_run_id, script_sha256, skip_indexing,
			tenant_uuid
		) VALUES (
			@workflow_id, @run_id, @script_name, @execution_metadata, @started_at,
			@status, 0, @previous_run_id, '', @skip_indexing, @tenant_uuid
		)
		ON CONFLICT (tenant_uuid, workflow_id, run_id) DO NOTHING
		RETURNING id`

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	args := pgx.NamedArgs{
		"workflow_id":        workflowID,
		"run_id":             runID,
		"script_name":        scriptName,
		"execution_metadata": executionMetadata,
		"started_at":         startedAt,
		"status":             status,
		"previous_run_id":    previousRunID,
		"skip_indexing":      skipIndexing,
		"tenant_uuid":        tenantUUID,
	}

	q := p.getQuerier(ctx)
	var id int64
	err := q.QueryRow(ctx, query, args).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Conflict occurred, get existing ID
			var existingID int64
			err = q.QueryRow(ctx,
				`SELECT id FROM script_workflow_runs
				 WHERE tenant_uuid = @tenant_uuid
				   AND workflow_id = @workflow_id AND run_id = @run_id`,
				pgx.NamedArgs{"tenant_uuid": tenantUUID, "workflow_id": workflowID, "run_id": runID},
			).Scan(&existingID)
			if err != nil {
				return 0, fmt.Errorf("failed to get existing workflow run: %w", err)
			}
			return existingID, nil
		}
		return 0, err
	}
	return id, nil
}

// InsertTemporalWorkflowRun inserts a row into temporal_runs at workflow start.
// Nil values for optional fields are stored as NULL. ON CONFLICT DO NOTHING.
func (p *PGXStore) InsertTemporalWorkflowRun(ctx context.Context, workflowID, runID, workflowType string, startedAt time.Time, parentWorkflowID, parentRunID *string) error {
	q := p.getQuerier(ctx)
	_, err := q.Exec(ctx, `
		INSERT INTO temporal_runs
			(workflow_id, run_id, workflow_type, status, started_at,
			 parent_workflow_id, parent_run_id, tenant_uuid)
		VALUES
			(@workflow_id, @run_id, @workflow_type, 'RUNNING', @started_at,
			 @parent_workflow_id, @parent_run_id, @tenant_uuid)
		ON CONFLICT (tenant_uuid, workflow_id, run_id) DO NOTHING`,
		pgx.NamedArgs{
			"workflow_id":        workflowID,
			"run_id":             runID,
			"workflow_type":      workflowType,
			"started_at":         startedAt,
			"parent_workflow_id": parentWorkflowID,
			"parent_run_id":      parentRunID,
			"tenant_uuid":        tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		},
	)
	return err
}

// UpdateWorkflowRunScriptID updates only the script_id field for a workflow run
// This is used by the workflow itself after version selection to record which script version was used
func (p *PGXStore) UpdateWorkflowRunScriptID(ctx context.Context, workflowID, runID string, scriptID uuid.UUID) error {
	query := `
		UPDATE script_workflow_runs
		SET script_id = @script_id, updated_at = NOW()
		WHERE workflow_id = @workflow_id AND run_id = @run_id
		  AND tenant_uuid = @tenant_uuid`

	args := pgx.NamedArgs{
		"workflow_id": workflowID,
		"run_id":      runID,
		"script_id":   scriptID,
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	q := p.getQuerier(ctx)
	_, err := q.Exec(ctx, query, args)
	return err
}

// UpdateSkippedWorkflowRunCompletedAt records workflow close time for runs that opt out of indexing.
func (p *PGXStore) UpdateSkippedWorkflowRunCompletedAt(ctx context.Context, workflowID, runID string, completedAt time.Time) error {
	query := `
		UPDATE script_workflow_runs
		SET completed_at = @completed_at, updated_at = NOW()
		WHERE workflow_id = @workflow_id AND run_id = @run_id AND skip_indexing = TRUE
		  AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	_, err := q.Exec(ctx, query, pgx.NamedArgs{
		"workflow_id":  workflowID,
		"run_id":       runID,
		"completed_at": completedAt,
		"tenant_uuid":  tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	return err
}

// GetWorkflowRun retrieves a workflow run by workflow ID and run ID
func (p *PGXStore) GetWorkflowRun(ctx context.Context, workflowID, runID string) (*store.WorkflowRun, error) {
	query := `
		SELECT id, tenant_uuid, workflow_id, run_id, script_id, script_name, script_sha256, workflow_name,
		       execution_metadata, started_at, completed_at, status, indexed_by_version,
		       script_workflow_indexed_at, last_analyzed_at, indexing_error, indexing_retries,
		       previous_run_id, created_at, updated_at, skip_indexing, history_length, created_by
		FROM script_workflow_runs
		WHERE workflow_id = @workflow_id AND run_id = @run_id
		  AND tenant_uuid = @tenant_uuid`

	args := pgx.NamedArgs{
		"workflow_id": workflowID,
		"run_id":      runID,
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx, query, args)
	if err != nil {
		return nil, err
	}

	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[store.WorkflowRun])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrRowNotFound
		}
		return nil, err
	}

	return &row, nil
}

// GetRunningWorkflowRuns returns running workflow runs for the tenant in ctx
// (the default tenant when ctx carries none).
func (p *PGXStore) GetRunningWorkflowRuns(ctx context.Context) ([]store.WorkflowRun, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		SELECT id, tenant_uuid, workflow_id, run_id, script_id, script_name, script_sha256, workflow_name,
		       execution_metadata, started_at, completed_at, status, indexed_by_version,
		       script_workflow_indexed_at, last_analyzed_at, indexing_error, indexing_retries,
		       previous_run_id, created_at, updated_at, skip_indexing, history_length, created_by
		FROM script_workflow_runs
		WHERE status = 'RUNNING'
		  AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	rows, err := q.Query(ctx, query, pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[store.WorkflowRun])
}

// InsertREPLSession inserts a new REPL session record.
// On conflict i.e. duplicate (tenant_uuid, workflow_id, run_id), does nothing and returns existing ID.
func (p *PGXStore) InsertREPLSession(ctx context.Context, workflowID, runID, userID, clusterID, datacenterID, sessionName string, startedAt time.Time) (int64, error) {
	q := p.getQuerier(ctx)
	query := `
		INSERT INTO repl_sessions (tenant_uuid, workflow_id, run_id, user_id, cluster_id, datacenter_id, session_name, started_at)
		VALUES (@tenant_uuid::uuid, @workflow_id, @run_id, @user_id, @cluster_id, @datacenter_id, NULLIF(@session_name, ''), @started_at)
		ON CONFLICT (tenant_uuid, workflow_id, run_id) DO NOTHING
		RETURNING id`

	args := pgx.NamedArgs{
		"tenant_uuid":   tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":   workflowID,
		"run_id":        runID,
		"user_id":       userID,
		"cluster_id":    clusterID,
		"datacenter_id": datacenterID,
		"session_name":  sessionName,
		"started_at":    startedAt,
	}

	var id int64
	err := q.QueryRow(ctx, query, args).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Conflict: fetch existing row's ID
			var existingID int64
			lookupErr := q.QueryRow(ctx,
				`SELECT id FROM repl_sessions WHERE tenant_uuid = @tenant_uuid::uuid AND workflow_id = @workflow_id AND run_id = @run_id`,
				pgx.NamedArgs{
					"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
					"workflow_id": workflowID,
					"run_id":      runID,
				},
			).Scan(&existingID)
			if lookupErr != nil {
				return 0, fmt.Errorf("failed to get existing REPL session: %w", lookupErr)
			}
			return existingID, nil
		}
		return 0, fmt.Errorf("failed to insert REPL session: %w", err)
	}
	return id, nil
}

// UpdateREPLSessionStatus updates the status and completion time of a REPL session.
func (p *PGXStore) UpdateREPLSessionStatus(ctx context.Context, workflowID, runID, status string, completedAt *time.Time) error {
	q := p.getQuerier(ctx)
	query := `
		UPDATE repl_sessions
		SET status = @status, completed_at = @completed_at, updated_at = NOW()
		WHERE tenant_uuid = @tenant_uuid::uuid AND workflow_id = @workflow_id AND run_id = @run_id`

	args := pgx.NamedArgs{
		"tenant_uuid":  tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":  workflowID,
		"run_id":       runID,
		"status":       status,
		"completed_at": completedAt,
	}

	cmdTag, err := q.Exec(ctx, query, args)
	if err != nil {
		return fmt.Errorf("failed to update REPL session status: %w", err)
	}
	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}
	return nil
}

// ListREPLSessions returns REPL sessions optionally filtered by user ID.
func (p *PGXStore) ListREPLSessions(ctx context.Context, userID string) ([]*store.REPLSession, error) {
	q := p.getQuerier(ctx)
	query := `
		SELECT id, tenant_uuid, workflow_id, run_id, user_id, cluster_id, datacenter_id, session_name, started_at, completed_at, status
		FROM repl_sessions
		WHERE tenant_uuid = @tenant_uuid::uuid`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}

	if userID != "" {
		query += ` AND user_id = @user_id`
		args["user_id"] = userID
	}

	query += ` ORDER BY started_at DESC LIMIT 1000`

	rows, err := q.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to list REPL sessions: %w", err)
	}
	defer rows.Close()

	var sessions []*store.REPLSession
	for rows.Next() {
		var s store.REPLSession
		if err := rows.Scan(&s.ID, &s.TenantUUID, &s.WorkflowID, &s.RunID, &s.UserID, &s.ClusterID, &s.DatacenterID, &s.SessionName, &s.StartedAt, &s.CompletedAt, &s.Status); err != nil {
			return nil, fmt.Errorf("failed to scan REPL session: %w", err)
		}
		sessions = append(sessions, &s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating REPL sessions: %w", err)
	}
	return sessions, nil
}

func (p *PGXStore) GetREPLSessionName(ctx context.Context, workflowID string) (*string, error) {
	q := p.getQuerier(ctx)
	query := `
		SELECT session_name
		FROM repl_sessions
		WHERE tenant_uuid = @tenant_uuid::uuid AND workflow_id = @workflow_id`

	args := pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id": workflowID,
	}

	var name *string
	row := q.QueryRow(ctx, query, args)
	err := row.Scan(&name)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get REPL session name: %w", err)
	}
	return name, nil
}

func (p *PGXStore) UpdateREPLSessionName(ctx context.Context, workflowID, sessionName string) error {
	q := p.getQuerier(ctx)
	query := `
		UPDATE repl_sessions
		SET session_name = NULLIF(@session_name, '')
		WHERE tenant_uuid = @tenant_uuid::uuid AND workflow_id = @workflow_id`

	args := pgx.NamedArgs{
		"tenant_uuid":  tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"workflow_id":  workflowID,
		"session_name": sessionName,
	}

	cmdTag, err := q.Exec(ctx, query, args)
	if err != nil {
		return fmt.Errorf("failed to update REPL session name: %w", err)
	}
	if cmdTag.RowsAffected() == 0 {
		return store.ErrRowNotFound
	}
	return nil
}

func (p *PGXStore) UpdateScriptTags(ctx context.Context, scriptID uuid.UUID, tags []string) error {
	// Ensure tags is never nil - use empty array instead to satisfy NOT NULL constraint
	if tags == nil {
		tags = []string{}
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	query := `
		UPDATE scripts SET tags = @tags WHERE id = @scriptID AND tenant_uuid = @tenant_uuid`

	q := p.getQuerier(ctx)
	args := pgx.NamedArgs{
		"scriptID":    scriptID,
		"tags":        tags,
		"tenant_uuid": tenantUUID,
	}

	_, err := q.Exec(ctx, query, args)
	if err != nil {
		return fmt.Errorf("failed to update script tags: %w", err)
	}
	return nil
}
