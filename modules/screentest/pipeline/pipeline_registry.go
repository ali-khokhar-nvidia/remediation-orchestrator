// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// EncodeSpec encodes a spec dict the way the pipeline registry records it.
// Map keys marshal sorted, so one dict has one encoding however the script
// built it. The dict is encoded before any parsing, so a recorded spec is the
// script's own whatever the parser does
func EncodeSpec(raw map[string]any) ([]byte, error) {
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("pipeline spec is not plain data: %w", err)
	}
	return encoded, nil
}

// RegisterPipelineArgs is one tick's pipeline as the registry records it.
// Name is also the run-selection tag every run the pipeline launches carries.
// Spec comes from EncodeSpec in workflow code, so the activity stores the
// script's bytes rather than a re-encoding of a decoded dict
type RegisterPipelineArgs struct {
	Scope    PipelineScope
	ScriptID uuid.UUID
	Name     string
	Spec     []byte
}

// PipelineNameTakenError refuses a pipeline a name another pipeline holds:
// pages select a pipeline by its name, and evidence reads select its runs by
// it, so a shared name would mix two pipelines' evidence
type PipelineNameTakenError struct {
	Name   string
	Scope  PipelineScope
	Holder PipelineScope
}

func (e *PipelineNameTakenError) Error() string {
	return fmt.Sprintf("pipeline %s/%s: pipeline name %q is already registered by %s/%s; rename one",
		e.Scope.ScriptName, e.Scope.EntrypointName, e.Name, e.Holder.ScriptName, e.Holder.EntrypointName)
}

// pgUniqueViolation is Postgres's error code (SQLSTATE) for a write that a unique index refused
const pgUniqueViolation = "23505"

// RegisterPipeline records a pipeline and the spec it ticks with in one
// transaction. Re-registering an unchanged pipeline writes nothing, and a
// spec row is written once per script version
func RegisterPipeline(ctx context.Context, db txBeginner, args RegisterPipelineArgs) error {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return fmt.Errorf("register pipeline: %w", err)
	}
	if err = args.Scope.Validate(); err != nil {
		return fmt.Errorf("register pipeline: %w", err)
	}
	if args.ScriptID == uuid.Nil {
		return fmt.Errorf("register pipeline %s/%s: no script id", args.Scope.ScriptName, args.Scope.EntrypointName)
	}
	if args.Name == "" {
		return fmt.Errorf("register pipeline %s/%s: no name", args.Scope.ScriptName, args.Scope.EntrypointName)
	}
	err = registerPipelineTx(ctx, db, tenantUUID, args)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != pgUniqueViolation || pgErr.ConstraintName != "uq_screentest_pipelines_name" {
		return err
	}
	// the violation aborted the transaction, which has rolled back by now, so
	// the holder is read on its own
	rows, holderErr := db.Query(ctx, `
		SELECT script_name, entrypoint_name FROM screentest_pipelines
		WHERE tenant_uuid = @tenant_uuid AND name = @name`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "name": args.Name})
	var holder PipelineScope
	if holderErr == nil {
		holder, holderErr = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[PipelineScope])
	}
	if holderErr != nil {
		// the holder renamed away in between, or the read failed: either
		// way a retry registers or names the holder
		return fmt.Errorf("register pipeline %s/%s: name %q was taken; read its holder: %w",
			args.Scope.ScriptName, args.Scope.EntrypointName, args.Name, holderErr)
	}
	return &PipelineNameTakenError{Name: args.Name, Scope: args.Scope, Holder: holder}
}

func registerPipelineTx(ctx context.Context, db txBeginner, tenantUUID uuid.UUID, args RegisterPipelineArgs) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("register pipeline %s/%s: begin: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err = tx.Exec(ctx, `
		INSERT INTO screentest_pipelines (tenant_uuid, script_name, entrypoint_name, name)
		VALUES (@tenant_uuid, @script_name, @entrypoint_name, @name)
		ON CONFLICT (tenant_uuid, script_name, entrypoint_name) DO UPDATE
		SET name = EXCLUDED.name,
		    updated_at = NOW()
		WHERE screentest_pipelines.name IS DISTINCT FROM EXCLUDED.name`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_name":     args.Scope.ScriptName,
			"entrypoint_name": args.Scope.EntrypointName,
			"name":            args.Name,
		}); err != nil {
		return fmt.Errorf("register pipeline %s/%s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	// the digest names the exact bytes stored beside it
	sum := sha256.Sum256(args.Spec)
	digest := hex.EncodeToString(sum[:])
	if _, err = tx.Exec(ctx, `
		INSERT INTO screentest_pipeline_specs (tenant_uuid, script_id, script_name, entrypoint_name, spec_digest, spec)
		VALUES (@tenant_uuid, @script_id, @script_name, @entrypoint_name, @digest, @spec::jsonb)
		ON CONFLICT DO NOTHING`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_id":       args.ScriptID,
			"script_name":     args.Scope.ScriptName,
			"entrypoint_name": args.Scope.EntrypointName,
			"digest":          digest,
			"spec":            string(args.Spec),
		}); err != nil {
		return fmt.Errorf("record pipeline %s/%s spec %s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, digest, err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("register pipeline %s/%s: commit: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	return nil
}

// RegisteredSpec pairs a tenant-visible definition with the scope used by evidence reads.
type RegisteredSpec struct {
	ScriptName     string
	EntrypointName string
	Spec           map[string]any
}

// ActivePipelineSpecs reads every matching definition of the tenant's active script version.
func ActivePipelineSpecs(ctx context.Context, db pgConn, name string) ([]RegisteredSpec, error) {
	tenant, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := db.Query(ctx, `
		SELECT p.script_name, p.entrypoint_name, s.spec
		FROM screentest_pipelines p
		JOIN tenant_visible_scripts v ON v.tenant_uuid = p.tenant_uuid AND v.name = p.script_name
		JOIN screentest_pipeline_specs s ON s.tenant_uuid = p.tenant_uuid AND s.script_id = v.id
			AND s.script_name = p.script_name AND s.entrypoint_name = p.entrypoint_name
		WHERE p.tenant_uuid = @tenant_uuid AND p.name = @name AND s.spec->>'name' = p.name
		ORDER BY s.spec_digest`, pgx.NamedArgs{"tenant_uuid": tenant, "name": name})
	if err != nil {
		return nil, err
	}
	specs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[RegisteredSpec])
	if err == nil && len(specs) == 0 {
		return nil, fmt.Errorf("%w: no active registered spec for pipeline %q", ErrResetValidation, name)
	}
	return specs, err
}

// PhaseResetTests identifies the evidence for one phase of an operator restart.
type PhaseResetTests struct {
	Phase PhaseType
	Tests []ResetTest
}

// PhaseResetDefinition pins the ordered affected phases for an activity retry.
type PhaseResetDefinition struct {
	Scope  PipelineScope
	Phases []PhaseResetTests
}
