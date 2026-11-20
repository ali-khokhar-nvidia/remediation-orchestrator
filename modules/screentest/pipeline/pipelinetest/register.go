// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package pipelinetest holds test fixtures for the screentest pipeline store
package pipelinetest

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// SeedRegisteredPipeline registers scope the way a tick does, with a spec named
// name grouping each phase at its scope level, so the store answers for scope
// as for a ticking pipeline
func SeedRegisteredPipeline(t testing.TB, ctx context.Context, pool *pgxpool.Pool, scope pipeline.PipelineScope, name string, phases []pipeline.SpecPhase) {
	t.Helper()
	if err := RegisterPipeline(ctx, pool, scope, name, phases); err != nil {
		t.Fatal(err)
	}
}

// RegisterPipeline is SeedRegisteredPipeline for callers that cannot fail a
// test from where they run, such as an HTTP handler serving a UI test
func RegisterPipeline(ctx context.Context, pool *pgxpool.Pool, scope pipeline.PipelineScope, name string, phases []pipeline.SpecPhase) error {
	tenantUUID := tenantcontext.ResolveUUIDFromContext(ctx)
	if tenantUUID == nil {
		return errors.New("no tenant in context")
	}
	var scriptID uuid.UUID
	if err := pool.QueryRow(ctx, `
		INSERT INTO scripts (tenant_uuid, name, contents) VALUES (@tenant_uuid, @name, @contents) RETURNING id`,
		pgx.NamedArgs{"tenant_uuid": *tenantUUID, "name": scope.ScriptName, "contents": "# " + uuid.NewString()},
	).Scan(&scriptID); err != nil {
		return err
	}
	rawPhases := make([]any, 0, len(phases))
	for _, phase := range phases {
		rawPhases = append(rawPhases, map[string]any{"name": string(phase.Name), "grouping": map[string]any{"unit": string(phase.ScopeLevel)}})
	}
	spec, err := pipeline.EncodeSpec(map[string]any{"name": name, "phases": rawPhases})
	if err != nil {
		return err
	}
	return pipeline.RegisterPipeline(ctx, pool, pipeline.RegisterPipelineArgs{
		Scope: scope, ScriptID: scriptID, Name: name, Spec: spec,
	})
}
