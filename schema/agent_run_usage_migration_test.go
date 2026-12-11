// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package schema_test

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/schema/schematest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
)

func TestAgentRunUsageMigrationPreservesExistingRuns(t *testing.T) {
	pool := dbtest.NewMaestroTestDBNoMigrate(t)
	schematest.MigrateTo(t, pool, 273)
	if _, err := pool.Exec(t.Context(), `INSERT INTO agent_runs (tenant_uuid, workflow_id, run_id, agent_label, initial_prompt, status, started_at, indexed_by_version) VALUES ('00000000-0000-0000-0000-000000000001', 'usage', 'run', 'test', 'prompt', 'COMPLETED', NOW(), 1)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		schematest.MigrateTo(t, pool, 274)
		var prompt string
		var model *string
		var input, output *int64
		if err := pool.QueryRow(t.Context(), `SELECT initial_prompt, model, tokens_input, tokens_output FROM agent_runs WHERE workflow_id = 'usage'`).Scan(&prompt, &model, &input, &output); err != nil {
			t.Fatal(err)
		}
		if prompt != "prompt" || model != nil || input != nil || output != nil {
			t.Fatal("migration changed existing run or invented usage")
		}
	}
	schematest.MigrateTo(t, pool, 273)
	var prompt string
	if err := pool.QueryRow(t.Context(), `SELECT initial_prompt FROM agent_runs WHERE workflow_id = 'usage'`).Scan(&prompt); err != nil {
		t.Fatal(err)
	}
	if prompt != "prompt" {
		t.Fatal("rollback lost the run")
	}
	schematest.MigrateTo(t, pool, 274)
}
