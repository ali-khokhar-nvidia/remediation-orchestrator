// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/breakfix"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/orchestration"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	knowledgestar "github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestSlurmNodeStateFactRegistration(t *testing.T) {
	catalog, catalogErr := newSlurmFactCatalog()
	if catalogErr != nil {
		t.Fatal(catalogErr)
	}
	sm := &Module{factCatalog: catalog}
	provider := scriptrt.WithModule("slurm", sm)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		provider,
	))
	_, loadErr := rt.LoadScript(&scriptrt.Script{Name: "catalog.star", Contents: `
def check_catalog():
    fact = slurm.facts.node_state
    if (fact.system, fact.name) != ("slurm", "node_state"):
        fail("incorrect Slurm fact identity")
    if fact.properties != {"fact_type": ["node_state"]}:
        fail("incorrect Slurm selector filters")

check_catalog()
`})
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	bm, constructErr := breakfix.NewModule(&breakfix.ModuleConfig{}, workertest.NewRecordingWorker(), nil)
	if constructErr != nil {
		t.Fatal(constructErr)
	}
	rt = scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		provider, scriptrt.WithModule("breakfix", bm),
	))
	session, registrationErr := rt.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: `
def repair_node(repair):
    """Admit a Slurm node.

    Args:
        repair: dict[string:any], The triggering provider observation.
    """
    pass

wf = register_workflow(repair_node)
breakfix.on_fact("repair_drain", wf, "slurm", slurm.facts.node_state, match={"state": "DRAIN"})
`})
	if registrationErr != nil {
		t.Fatal(registrationErr)
	}
	entrypoint, err := session.GetEntrypoint(scriptrt.EntrypointTypeOnFact, "repair_drain")
	if err != nil {
		t.Fatal(err)
	}
	trigger, err := scriptrt.GetEntrypointOpt[orchestration.Trigger](entrypoint, "opts")
	if err != nil {
		t.Fatal(err)
	}
	if trigger.Source != "slurm" || trigger.FactName != slurmNodeStateFactType || trigger.Fact.System != slurmKnowledgeGraphSystem || !slices.Equal(trigger.Fact.Properties, []knowledge.Property{{Type: "fact_type", Value: slurmNodeStateFactType}}) || trigger.Match["state"] != "DRAIN" {
		t.Fatalf("unexpected registered trigger: %+v", trigger)
	}
}

func TestSlurmNodeStateFactProperties(t *testing.T) {
	fact := slurmKnowledgeGraphFact(slurmKnowledgeGraphNode{
		nodeID: "node-001", states: []string{"DOWN", "DRAIN"}, reason: "health check failed",
		reasonSetByUser: "healthcheck", reservations: []string{"repair", "diagnostics"},
	})
	want := []knowledge.Property{
		{Type: "hostname", Value: "node-001"},
		{Type: "state", Value: "DOWN"},
		{Type: "state", Value: "DRAIN"},
		{Type: "reason", Value: "health check failed"},
		{Type: "reason_set_by_user", Value: "healthcheck"},
		{Type: "reservation", Value: "repair"},
		{Type: "reservation", Value: "diagnostics"},
	}
	if fact.System != "slurm" || fact.SystemKey != "node-001" || !slices.Equal(fact.Properties, want) {
		t.Fatalf("unexpected published fact: %+v", fact)
	}
}

func TestSlurmKnowledgeGraphPrepopulatePublishesNonDefaultTenant(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())

	if _, err := PrepopulateDB(ctxA, pool, 5, 2, 2, true, false, false); err != nil {
		t.Fatalf("PrepopulateDB failed: %v", err)
	}

	if got := countCurrentSlurmKnowledgeFactsForTenant(t, pool, tenantA); got != 5 {
		t.Fatalf("non-default Slurm seed KG facts = %d, want 5", got)
	}
	if !currentSlurmFactExists(t, pool, tenantA, "nvl72001-T01") {
		t.Fatalf("expected non-default seeded Slurm KG fact")
	}
	catalog, catalogErr := newSlurmFactCatalog()
	if catalogErr != nil {
		t.Fatal(catalogErr)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithModule("slurm", &Module{factCatalog: catalog}),
	))
	session, loadErr := rt.LoadScript(&scriptrt.Script{Name: "selector.star", Contents: "selector = slurm.facts.node_state"})
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	value, selectorErr := session.GetGlobal("selector")
	if selectorErr != nil {
		t.Fatal(selectorErr)
	}
	_, factSelector, selectorErr := knowledgestar.FactFromStarValue(value)
	if selectorErr != nil {
		t.Fatal(selectorErr)
	}
	seq, _, queryErr := knowledge.New(pool).Query(ctxA, &knowledge.Query{
		System: factSelector.System, Properties: factSelector.Properties,
	})
	if queryErr != nil {
		t.Fatal(queryErr)
	}
	count := 0
	for fact, factErr := range seq {
		if factErr != nil {
			t.Fatal(factErr)
		}
		if fact.ValidFrom.IsZero() || fact.TenantUUID != tenantA {
			t.Fatalf("invalid fact identity: %+v", fact)
		}
		count++
	}
	// The catalog remains available while fact_type publication is disabled.
	if count != 0 {
		t.Fatalf("node_state query returned %d facts with publication disabled, want 0", count)
	}
}

func slurmKGRows(clusterID string, nodes ...NodeRowContent) SlurmDBRowsContent {
	return SlurmDBRowsContent{
		ClusterID: clusterID,
		NodeRows:  nodes,
	}
}

func slurmKGNode(clusterID, nodeID, state string) NodeRowContent {
	return NodeRowContent{
		ClusterID:     clusterID,
		NodeID:        nodeID,
		ScontrolState: []string{state},
	}
}

func currentSlurmFactExists(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, systemKey string) bool {
	t.Helper()

	var count int
	if err := pool.QueryRow(context.Background(), `
		SELECT COUNT(*)
		FROM knowledgegraph_facts
		WHERE system = @system
		  AND tenant_uuid = @tenant_uuid
		  AND system_key = @system_key
		  AND upper(valid_at) IS NULL`,
		pgx.NamedArgs{
			"system":      slurmKnowledgeGraphSystem,
			"tenant_uuid": tenantUUID,
			"system_key":  systemKey,
		},
	).Scan(&count); err != nil {
		t.Fatalf("count current Slurm KG fact: %v", err)
	}
	return count > 0
}

func countCurrentSlurmKnowledgeFactsForTenant(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID) int {
	t.Helper()

	var count int
	err := pool.QueryRow(context.Background(), `
		SELECT COUNT(DISTINCT f.fact_id)
		FROM knowledgegraph_facts f
		WHERE f.system = @system
		  AND f.tenant_uuid = @tenant_uuid
		  AND upper(f.valid_at) IS NULL
		`,
		pgx.NamedArgs{
			"system":      slurmKnowledgeGraphSystem,
			"tenant_uuid": tenantUUID,
		},
	).Scan(&count)
	if err != nil {
		t.Fatalf("count current Slurm KG facts for tenant: %v", err)
	}
	return count
}
