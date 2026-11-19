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
	"strings"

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

// pipelineRegistered reports whether a tick has registered scope: a scope
// owns pipeline state only once its pipeline is known by its own spec
func pipelineRegistered(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) (bool, error) {
	var registered bool
	err := db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM screentest_pipelines
			WHERE tenant_uuid = @tenant_uuid AND script_name = @script_name AND entrypoint_name = @entrypoint_name)`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "script_name": scope.ScriptName, "entrypoint_name": scope.EntrypointName},
	).Scan(&registered)
	if err != nil {
		return false, fmt.Errorf("read pipeline %s/%s registration: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return registered, nil
}

// requireRegisteredPipeline refuses a scope no tick has registered. classify
// marks only the refusal as the caller's mistake: a failed read is left
// unclassified so a retry can still succeed
func requireRegisteredPipeline(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, classify func(error) error) error {
	registered, err := pipelineRegistered(ctx, db, tenantUUID, scope)
	if err != nil {
		return err
	}
	if !registered {
		return classify(fmt.Errorf("unregistered pipeline scope %s/%s; no tick of it has registered its pipeline", scope.ScriptName, scope.EntrypointName))
	}
	return nil
}

// SpecPhase is a registered spec's phase as far as the store reads it
type SpecPhase struct {
	Name PhaseType
	// ScopeLevel is the level an override on this phase is filed at
	ScopeLevel ScopeLevel
}

// specPhases reads scope's phases from the spec the tenant's active script
// ticks with, so a spec change reaches the store with the release that ships
// it. A script that has not ticked since its activation has no row yet, so
// the newest recorded spec answers until it does. A scope no tick has registered
// has no spec and reads as nil
func specPhases(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) ([]SpecPhase, error) {
	var raw []byte
	err := db.QueryRow(ctx, `
		SELECT spec.spec
		FROM screentest_pipeline_specs spec
		LEFT JOIN tenant_visible_scripts active
		  ON active.tenant_uuid = spec.tenant_uuid AND active.name = spec.script_name AND active.id = spec.script_id
		WHERE spec.tenant_uuid = @tenant_uuid
		  AND spec.script_name = @script_name
		  AND spec.entrypoint_name = @entrypoint_name
		ORDER BY active.id IS NOT NULL DESC, spec.created_at DESC, spec.spec_digest
		LIMIT 1`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "script_name": scope.ScriptName, "entrypoint_name": scope.EntrypointName},
	).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	phases, err := DecodeSpecPhases(raw)
	if err != nil {
		return nil, fmt.Errorf("decode pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return phases, nil
}

// DecodeSpecPhases reads the phases out of a spec as EncodeSpec recorded it.
// The store cannot import the spec's parser, so this reads only the two keys
// it needs, the way the parser reads them
func DecodeSpecPhases(encoded []byte) ([]SpecPhase, error) {
	var spec struct {
		Phases []struct {
			Name     string `json:"name"`
			Grouping struct {
				Unit string `json:"unit"`
			} `json:"grouping"`
		} `json:"phases"`
	}
	if err := json.Unmarshal(encoded, &spec); err != nil {
		return nil, err
	}
	phases := make([]SpecPhase, 0, len(spec.Phases))
	for _, phase := range spec.Phases {
		// node-grouped phases file at the domain, as every phase but a
		// rack-grouped one always has; an absent unit is the parser's domain
		level := ScopeLevelDomain
		if ScopeLevel(phase.Grouping.Unit) == ScopeLevelRack {
			level = ScopeLevelRack
		}
		phases = append(phases, SpecPhase{Name: NormalizePhaseToken(phase.Name), ScopeLevel: level})
	}
	return phases, nil
}

// specPhaseLevel is phase's scope level in scope's spec; the error names the
// spec's phases so a misspelled phase is diagnosable from the message alone
func specPhaseLevel(scope PipelineScope, phases []SpecPhase, phase PhaseType) (ScopeLevel, error) {
	known := make([]string, 0, len(phases))
	for _, registered := range phases {
		if registered.Name == phase {
			return registered.ScopeLevel, nil
		}
		known = append(known, string(registered.Name))
	}
	return "", fmt.Errorf("phase %q is not in pipeline %s/%s's spec; its phases: %s",
		phase, scope.ScriptName, scope.EntrypointName, strings.Join(known, ", "))
}
