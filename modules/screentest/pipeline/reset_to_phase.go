// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/jackc/pgx/v5"
)

// ResetDomainToPhaseArgs pins the definition and exact selection before Temporal retries the write.
type ResetDomainToPhaseArgs struct {
	Definition              PhaseResetDefinition
	DomainName              string
	DatacenterNodeIDs       []string
	DatacenterNodeHostnames map[string]string
	CreatedBy               string
	ResetAt                 time.Time
}

// ResetDomainToPhase records one restart across all selected nodes and suites.
// The cutoffs also cover tests without history, so a node never needs a synthetic pass or state row.
func ResetDomainToPhase(ctx context.Context, db txBeginner, args ResetDomainToPhaseArgs) error {
	def := args.Definition
	if err := def.Scope.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrResetValidation, err)
	}
	if strings.TrimSpace(args.DomainName) == "" || strings.TrimSpace(args.CreatedBy) == "" || args.ResetAt.IsZero() || len(args.DatacenterNodeIDs) == 0 || len(def.Phases) == 0 {
		return fmt.Errorf("%w: domain, actor, reset time, nodes and phases are required", ErrResetValidation)
	}
	tenant, err := resolveTenantFromContext(ctx)
	if err != nil {
		return err
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err = getNodeStatesForUpdate(ctx, tx, args.DatacenterNodeIDs, def.Scope); err != nil {
		return err
	}
	phases := make([]string, 0, len(def.Phases))
	for _, part := range def.Phases {
		if !part.Phase.Valid() || part.Phase == PhaseNone || len(part.Tests) == 0 {
			return fmt.Errorf("%w: invalid restart phase %q or empty test list", ErrResetValidation, part.Phase)
		}
		phases = append(phases, string(part.Phase))
		for _, test := range part.Tests {
			if strings.TrimSpace(test.ScriptName) == "" || strings.TrimSpace(test.WorkflowName) == "" {
				return fmt.Errorf("%w: incomplete test in phase %s", ErrResetValidation, part.Phase)
			}
			err = insertScreentestResets(ctx, tx, args.CreatedBy, insertScreentestResetsArgs{
				Scope: def.Scope, DatacenterNodeIDs: args.DatacenterNodeIDs, ResetAt: args.ResetAt,
				TestScriptName: test.ScriptName, TestWorkflowName: testnames.NormalizeTestWorkflowName(test.WorkflowName),
				SuiteName: test.SuiteName, RestartPhase: part.Phase,
			})
			if err != nil {
				return err
			}
		}
	}
	target := def.Phases[0].Phase
	if err = InsertResetTransitions(ctx, tx, def.Scope, args.DatacenterNodeIDs, args.DatacenterNodeHostnames, args.DomainName, "", args.CreatedBy, target, args.ResetAt); err != nil {
		return err
	}
	// Link to the same marker on every retry. A later transition wins even if
	// its timestamp ties the reset's at PostgreSQL precision.
	_, err = tx.Exec(ctx, `
		UPDATE screentest_pipeline_node_state ns
		SET current_phase = t.phase, current_phase_status = 'DISCOVERED', next_step = t.phase,
			current_test_workflow_name = NULL, current_screentest_orchestration_id = NULL,
			last_transition_at = t.created_at, last_transition_id = t.id, updated_at = t.created_at
		FROM screentest_pipeline_node_transitions t
		WHERE t.tenant_uuid = @tenant AND t.script_name = @script AND t.entrypoint_name = @entrypoint
			AND t.datacenter_node_id = ANY(@nodes::text[]) AND t.transition_type = 'RESET'
			AND t.created_at = @reset_at AND t.phase = @target
			AND ns.tenant_uuid = t.tenant_uuid AND ns.script_name = t.script_name
			AND ns.entrypoint_name = t.entrypoint_name AND ns.datacenter_node_id = t.datacenter_node_id
			AND ns.current_phase = ANY(@phases::text[])
			AND (ns.last_transition_at, COALESCE(ns.last_transition_id,0)) < (t.created_at,t.id)`,
		pgx.NamedArgs{"tenant": tenant, "script": def.Scope.ScriptName, "entrypoint": def.Scope.EntrypointName, "nodes": args.DatacenterNodeIDs, "phases": phases, "target": target, "reset_at": args.ResetAt})
	if err != nil {
		return fmt.Errorf("rewind pipeline state to %s: %w", target, err)
	}
	return tx.Commit(ctx)
}
