// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type slurmTenantRowCounts struct {
	nodes            int
	reservations     int
	partitions       int
	nodeReservations int
	nodePartitions   int
}

func TestCountMultipleReservationNodes(t *testing.T) {
	asOf := time.Date(2026, 8, 28, 12, 0, 0, 0, time.UTC)
	config := MultipleReservationMetricConfig{
		AutomationReservations:            []string{"automation-primary", "automation-secondary"},
		AllowedOverlapReservations:        []string{"allowed-secondary"},
		AllowedOverlapReservationPrefixes: []string{"maintenance-"},
	}
	tests := []struct {
		name         string
		nodes        []NodeRowContent
		reservations []ReservationRowContent
		want         int64
	}{
		{
			name: "automation reservation with another reservation",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-primary", "workload"}},
			},
			want: 1,
		},
		{
			name: "multiple reservations without automation",
			nodes: []NodeRowContent{
				{Reservations: []string{"workload-a", "workload-b"}},
			},
		},
		{
			name: "automation reservation alone",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-secondary"}},
			},
		},
		{
			name: "allowed secondary reservations",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-primary", "maintenance-window"}},
				{Reservations: []string{"automation-secondary", "allowed-secondary"}},
			},
		},
		{
			name: "allowed secondary plus conflicting reservation",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-primary", "maintenance-window", "workload"}},
			},
			want: 1,
		},
		{
			name: "counts matching nodes",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-primary", "workload-a"}},
				{Reservations: []string{"automation-secondary", "workload-b"}},
				{Reservations: []string{"automation-primary"}},
			},
			want: 2,
		},
		{
			name: "only counts active reservations",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-primary", "starting-now"}},
				{Reservations: []string{"automation-primary", "ending-now"}},
				{Reservations: []string{"automation-primary", "future"}},
			},
			reservations: []ReservationRowContent{
				{Name: "automation-primary", StartTime: asOf.Add(-time.Hour), EndTime: asOf.Add(time.Hour)},
				{Name: "starting-now", StartTime: asOf, EndTime: asOf.Add(time.Hour)},
				{Name: "ending-now", StartTime: asOf.Add(-time.Hour), EndTime: asOf},
				{Name: "future", StartTime: asOf.Add(time.Hour), EndTime: asOf.Add(2 * time.Hour)},
			},
			want: 1,
		},
		{
			name: "ignores reservations without a reservation row",
			nodes: []NodeRowContent{
				{Reservations: []string{"automation-primary", "missing"}},
			},
			reservations: []ReservationRowContent{
				{Name: "automation-primary", StartTime: asOf.Add(-time.Hour), EndTime: asOf.Add(time.Hour)},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reservations := tt.reservations
			if reservations == nil {
				reservations = activeReservationRowsForTest(tt.nodes, asOf)
			}
			rowContents := SlurmDBRowsContent{
				NodeRows:        tt.nodes,
				ReservationRows: reservations,
			}
			if got := countMultipleReservationNodes(rowContents, asOf, config); got != tt.want {
				t.Errorf("countMultipleReservationNodes() = %d, want %d", got, tt.want)
			}
		})
	}
}

func activeReservationRowsForTest(nodes []NodeRowContent, asOf time.Time) []ReservationRowContent {
	seen := map[string]bool{}
	var reservations []ReservationRowContent
	for _, node := range nodes {
		for _, name := range node.Reservations {
			if seen[name] {
				continue
			}
			seen[name] = true
			reservations = append(reservations, ReservationRowContent{
				Name:      name,
				StartTime: asOf.Add(-time.Hour),
				EndTime:   asOf.Add(time.Hour),
			})
		}
	}
	return reservations
}

func TestMultipleReservationMetricConfigValidate(t *testing.T) {
	tests := []struct {
		name      string
		config    MultipleReservationMetricConfig
		wantError bool
	}{
		{
			name: "omitted configuration is valid",
		},
		{
			name: "automation reservations are valid",
			config: MultipleReservationMetricConfig{
				AutomationReservations: []string{"automation-primary"},
			},
		},
		{
			name: "complete configuration is valid",
			config: MultipleReservationMetricConfig{
				AutomationReservations:            []string{"automation-primary"},
				AllowedOverlapReservations:        []string{"allowed-secondary"},
				AllowedOverlapReservationPrefixes: []string{"maintenance-"},
			},
		},
		{
			name: "allowed overlap without automation is invalid",
			config: MultipleReservationMetricConfig{
				AllowedOverlapReservations: []string{"allowed-secondary"},
			},
			wantError: true,
		},
		{
			name: "empty automation reservation is invalid",
			config: MultipleReservationMetricConfig{
				AutomationReservations: []string{""},
			},
			wantError: true,
		},
		{
			name: "empty allowed overlap prefix is invalid",
			config: MultipleReservationMetricConfig{
				AutomationReservations:            []string{"automation-primary"},
				AllowedOverlapReservationPrefixes: []string{""},
			},
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.config.Validate(); (err != nil) != tt.wantError {
				t.Errorf("Validate() error = %v, wantError %v", err, tt.wantError)
			}
		})
	}
}

func TestMarkNodeAsStaleResolvesTenantScope(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	tenantB := uuid.MustParse("22222222-2222-2222-2222-222222222222")

	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, stale)
		VALUES (@tenant_uuid, @cluster_id, @node_id, @scontrol_state, false)`,
		pgx.NamedArgs{
			"tenant_uuid":    tenantB,
			"cluster_id":     "shared-cluster",
			"node_id":        "shared-node",
			"scontrol_state": []string{"IDLE"},
		})
	if err != nil {
		t.Fatalf("failed to seed tenant B node: %v", err)
	}

	activities := &slurmActivities{pool: pool}
	args := markNodeAsStaleArgs{ClusterID: "shared-cluster", NodeID: "shared-node"}

	if _, err := activities.markNodeAsStale(tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()), args); err != nil {
		t.Fatalf("failed to mark tenant A node stale: %v", err)
	}
	if stale := slurmNodeStale(t, pool, tenantB, "shared-cluster", "shared-node"); stale {
		t.Fatal("tenant A stale mark changed tenant B node")
	}

	if _, err := activities.markNodeAsStale(tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String()), args); err != nil {
		t.Fatalf("failed to mark tenant B node stale: %v", err)
	}
	if stale := slurmNodeStale(t, pool, tenantB, "shared-cluster", "shared-node"); !stale {
		t.Fatal("tenant B stale mark did not update tenant B node")
	}
}

func TestMarkNodesAsStaleBatchUpdate(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	tenantB := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	clusterID := "cluster-1"
	otherCluster := "cluster-2"

	seedNode := func(tenantUUID uuid.UUID, cluster, nodeID string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, stale)
			VALUES (@tenant_uuid, @cluster_id, @node_id, @scontrol_state, false)`,
			pgx.NamedArgs{
				"tenant_uuid":    tenantUUID,
				"cluster_id":     cluster,
				"node_id":        nodeID,
				"scontrol_state": []string{"IDLE"},
			}); err != nil {
			t.Fatalf("seed %s/%s/%s: %v", tenantUUID, cluster, nodeID, err)
		}
	}
	seedNode(tenantA, clusterID, "node-1")
	seedNode(tenantA, clusterID, "node-2")
	seedNode(tenantA, clusterID, "node-3")
	seedNode(tenantA, clusterID, "untouched")
	seedNode(tenantA, otherCluster, "node-1")
	seedNode(tenantB, clusterID, "node-1")

	activities := &slurmActivities{pool: pool}

	if _, err := activities.markNodesAsStale(
		tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()),
		markNodesAsStaleArgs{ClusterID: clusterID, NodeIDs: []string{"node-1", "node-2", "node-3"}},
	); err != nil {
		t.Fatalf("markNodesAsStale: %v", err)
	}

	checks := []struct {
		tenant     uuid.UUID
		cluster    string
		nodeID     string
		wantStale  bool
		failReason string
	}{
		{tenantA, clusterID, "node-1", true, "tenant A node-1 should be stale"},
		{tenantA, clusterID, "node-2", true, "tenant A node-2 should be stale"},
		{tenantA, clusterID, "node-3", true, "tenant A node-3 should be stale"},
		{tenantA, clusterID, "untouched", false, "tenant A untouched node should remain non-stale"},
		{tenantA, otherCluster, "node-1", false, "tenant A node-1 in other cluster should remain non-stale"},
		{tenantB, clusterID, "node-1", false, "tenant B node-1 should remain non-stale"},
	}
	for _, c := range checks {
		if got := slurmNodeStale(t, pool, c.tenant, c.cluster, c.nodeID); got != c.wantStale {
			t.Errorf("%s: got stale=%v, want %v", c.failReason, got, c.wantStale)
		}
	}
}

func TestMarkNodesAsStaleEmptyListIsNoop(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	if _, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, stale)
		VALUES (@tenant_uuid, @cluster_id, @node_id, @scontrol_state, false)`,
		pgx.NamedArgs{
			"tenant_uuid":    tenantA,
			"cluster_id":     "cluster-1",
			"node_id":        "node-1",
			"scontrol_state": []string{"IDLE"},
		}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	activities := &slurmActivities{pool: pool}
	if _, err := activities.markNodesAsStale(
		tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()),
		markNodesAsStaleArgs{ClusterID: "cluster-1", NodeIDs: nil},
	); err != nil {
		t.Fatalf("markNodesAsStale empty: %v", err)
	}
	if slurmNodeStale(t, pool, tenantA, "cluster-1", "node-1") {
		t.Fatal("empty node_ids list should not change any rows")
	}
}

func TestSlurmStaleCleanupResolvesTenantScope(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	tenantB := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	clusterID := "shared-cluster"
	syncWriter := &slurmSyncWriter{pool: pool}

	seedSlurmRowsForTenant(t, pool, tenantB, clusterID, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))

	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()), SlurmDBRowsContent{ClusterID: clusterID}); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}
	if got := countSlurmRowsForTenant(t, pool, tenantB); got != (slurmTenantRowCounts{nodes: 1, reservations: 1, partitions: 1, nodeReservations: 1, nodePartitions: 1}) {
		t.Fatalf("tenant A stale cleanup changed tenant B rows: %+v", got)
	}

	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String()), SlurmDBRowsContent{ClusterID: clusterID}); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}
	if got := countSlurmRowsForTenant(t, pool, tenantB); got != (slurmTenantRowCounts{}) {
		t.Fatalf("tenant B stale cleanup left tenant B rows: %+v", got)
	}
}

func TestSlurmStaleClusterCleanupResolvesTenantScope(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	tenantB := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	syncWriter := &slurmSyncWriter{pool: pool}

	seedSlurmRowsForTenant(t, pool, tenantB, "tenant-b-stale", time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))

	input := SlurmDBRowsContent{
		ClusterID: "tenant-a-managed",
	}
	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()), input); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}
	if got := countSlurmRowsForTenant(t, pool, tenantB); got != (slurmTenantRowCounts{nodes: 1, reservations: 1, partitions: 1, nodeReservations: 1, nodePartitions: 1}) {
		t.Fatalf("tenant A stale-cluster cleanup changed tenant B rows: %+v", got)
	}

	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String()), input); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}
	if got := countSlurmRowsForTenant(t, pool, tenantB); got != (slurmTenantRowCounts{}) {
		t.Fatalf("tenant B stale-cluster cleanup left tenant B rows: %+v", got)
	}
}

// A sync stamps and prunes by the time it read Slurm, which can be well before
// it writes: it keeps every row it reported and drops the ones it did not.
func TestSlurmSyncPrunesByReadTime(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	syncWriter := &slurmSyncWriter{pool: pool}
	readAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedSlurmRowsForTenant(t, pool, tenant.DefaultTenantUUID, "cluster", readAt.Add(-time.Hour))

	node := NodeRowContent{ClusterID: "cluster", NodeID: "cluster-node", ScontrolState: []string{"IDLE"}}
	reported := node
	reported.Reservations = []string{"cluster-reservation"}
	reported.Partitions = []string{"cluster-partition"}
	if err := syncWriter.setSlurmDB(ctx, SlurmDBRowsContent{
		ClusterID:       "cluster",
		ReadAt:          readAt,
		NodeRows:        []NodeRowContent{reported},
		ReservationRows: []ReservationRowContent{{ClusterID: "cluster", Name: "cluster-reservation"}},
		PartitionRows:   []PartitionRowContent{{ClusterID: "cluster", Name: "cluster-partition"}},
	}); err != nil {
		t.Fatalf("setSlurmDB failed: %v", err)
	}
	if got := countSlurmRowsForTenant(t, pool, tenant.DefaultTenantUUID); got != (slurmTenantRowCounts{nodes: 1, reservations: 1, partitions: 1, nodeReservations: 1, nodePartitions: 1}) {
		t.Fatalf("sync pruned rows it reported: %+v", got)
	}

	if err := syncWriter.setSlurmDB(ctx, SlurmDBRowsContent{
		ClusterID: "cluster",
		ReadAt:    readAt.Add(time.Minute),
		NodeRows:  []NodeRowContent{node},
	}); err != nil {
		t.Fatalf("setSlurmDB failed: %v", err)
	}
	if got := countSlurmRowsForTenant(t, pool, tenant.DefaultTenantUUID); got != (slurmTenantRowCounts{nodes: 1}) {
		t.Fatalf("sync kept rows it no longer reported: %+v", got)
	}
}

func TestSlurmSyncKeepsStaleMarksSetAfterItsRead(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	syncWriter := &slurmSyncWriter{pool: pool}
	activities := &slurmActivities{pool: pool}
	node := NodeRowContent{ClusterID: "cluster", NodeID: "node", ScontrolState: []string{"IDLE"}}
	sync := func(readAt time.Time) bool {
		t.Helper()
		if err := syncWriter.setSlurmDB(ctx, SlurmDBRowsContent{ClusterID: node.ClusterID, ReadAt: readAt, NodeRows: []NodeRowContent{node}}); err != nil {
			t.Fatalf("setSlurmDB failed: %v", err)
		}
		var stale bool
		if err := pool.QueryRow(ctx, `SELECT stale FROM slurm_nodes WHERE node_id = @node_id`, pgx.NamedArgs{"node_id": node.NodeID}).Scan(&stale); err != nil {
			t.Fatalf("failed to read stale: %v", err)
		}
		return stale
	}
	sync(time.Time{})

	var readBeforeMark time.Time
	if err := pool.QueryRow(ctx, `SELECT now()`).Scan(&readBeforeMark); err != nil {
		t.Fatalf("failed to read the database time: %v", err)
	}
	if _, err := activities.markNodeAsStale(ctx, markNodeAsStaleArgs{ClusterID: node.ClusterID, NodeID: node.NodeID}); err != nil {
		t.Fatalf("markNodeAsStale failed: %v", err)
	}

	if !sync(readBeforeMark) {
		t.Fatal("a sync that read Slurm before the stale mark cleared it")
	}
	if sync(time.Time{}) {
		t.Fatal("a sync that read Slurm after the stale mark kept it")
	}
}

func TestSlurmSyncPersistsOverlappingTenantIdentities(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	defer pool.Close()

	tenantA := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	tenantB := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	syncWriter := &slurmSyncWriter{pool: pool}

	clusterID := "shared-cluster"
	nodeID := "shared-node"
	reservationName := "shared-reservation"
	partitionName := "shared-partition"
	startTime := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	tenantAEndTime := startTime.Add(time.Hour)
	tenantBEndTime := startTime.Add(2 * time.Hour)
	tenantAUpdatedEndTime := startTime.Add(3 * time.Hour)

	input := func(reason string, endTime time.Time) SlurmDBRowsContent {
		return SlurmDBRowsContent{
			ClusterID: clusterID,
			NodeRows: []NodeRowContent{{
				ClusterID:     clusterID,
				NodeID:        nodeID,
				ScontrolState: []string{"IDLE"},
				Reason:        reason,
				Reservations:  []string{reservationName},
				Partitions:    []string{partitionName},
			}},
			ReservationRows: []ReservationRowContent{{
				ClusterID: clusterID,
				Name:      reservationName,
				StartTime: startTime,
				EndTime:   endTime,
			}},
			PartitionRows: []PartitionRowContent{{
				ClusterID: clusterID,
				Name:      partitionName,
			}},
		}
	}

	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()), input("tenant-a-initial", tenantAEndTime)); err != nil {
		t.Fatalf("tenant A setSlurmDB failed: %v", err)
	}
	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String()), input("tenant-b", tenantBEndTime)); err != nil {
		t.Fatalf("tenant B setSlurmDB failed: %v", err)
	}

	if got := countSlurmRowsForTenant(t, pool, tenantA); got != (slurmTenantRowCounts{nodes: 1, reservations: 1, partitions: 1, nodeReservations: 1, nodePartitions: 1}) {
		t.Fatalf("tenant A rows were not persisted independently: %+v", got)
	}
	if got := countSlurmRowsForTenant(t, pool, tenantB); got != (slurmTenantRowCounts{nodes: 1, reservations: 1, partitions: 1, nodeReservations: 1, nodePartitions: 1}) {
		t.Fatalf("tenant B rows were not persisted independently: %+v", got)
	}

	if err := syncWriter.setSlurmDB(tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String()), input("tenant-a-updated", tenantAUpdatedEndTime)); err != nil {
		t.Fatalf("tenant A resync failed: %v", err)
	}

	tenantAReason, tenantAEnd := slurmNodeReasonAndReservationEnd(t, pool, tenantA, clusterID, nodeID, reservationName)
	if tenantAReason != "tenant-a-updated" {
		t.Fatalf("tenant A node reason was not updated: %q", tenantAReason)
	}
	if !tenantAEnd.Equal(tenantAUpdatedEndTime) {
		t.Fatalf("tenant A reservation end time was not updated: got %s want %s", tenantAEnd, tenantAUpdatedEndTime)
	}

	tenantBReason, tenantBEnd := slurmNodeReasonAndReservationEnd(t, pool, tenantB, clusterID, nodeID, reservationName)
	if tenantBReason != "tenant-b" {
		t.Fatalf("tenant A resync changed tenant B node reason: %q", tenantBReason)
	}
	if !tenantBEnd.Equal(tenantBEndTime) {
		t.Fatalf("tenant A resync changed tenant B reservation end time: got %s want %s", tenantBEnd, tenantBEndTime)
	}
}

func seedSlurmRowsForTenant(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, clusterID string, updatedAt time.Time) {
	t.Helper()

	ctx := context.Background()
	args := pgx.NamedArgs{
		"tenant_uuid":      tenantUUID,
		"cluster_id":       clusterID,
		"node_id":          clusterID + "-node",
		"reservation_name": clusterID + "-reservation",
		"partition_name":   clusterID + "-partition",
		"scontrol_state":   []string{"IDLE"},
		"start_time":       updatedAt.Add(-time.Hour),
		"end_time":         updatedAt.Add(time.Hour),
		"updated_at":       updatedAt,
	}

	_, err := pool.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, updated_at)
		VALUES (@tenant_uuid, @cluster_id, @node_id, @scontrol_state, @updated_at)`, args)
	if err != nil {
		t.Fatalf("failed to seed slurm_nodes: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_reservations (tenant_uuid, cluster_id, name, start_time, end_time, updated_at)
		VALUES (@tenant_uuid, @cluster_id, @reservation_name, @start_time, @end_time, @updated_at)`, args)
	if err != nil {
		t.Fatalf("failed to seed slurm_reservations: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_partitions (tenant_uuid, cluster_id, name, updated_at)
		VALUES (@tenant_uuid, @cluster_id, @partition_name, @updated_at)`, args)
	if err != nil {
		t.Fatalf("failed to seed slurm_partitions: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (tenant_uuid, cluster_id, node_id, reservation_name, updated_at)
		VALUES (@tenant_uuid, @cluster_id, @node_id, @reservation_name, @updated_at)`, args)
	if err != nil {
		t.Fatalf("failed to seed slurm_nodes_reservations: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO slurm_nodes_partitions (tenant_uuid, cluster_id, node_id, partition_name, updated_at)
		VALUES (@tenant_uuid, @cluster_id, @node_id, @partition_name, @updated_at)`, args)
	if err != nil {
		t.Fatalf("failed to seed slurm_nodes_partitions: %v", err)
	}
}

func slurmNodeStale(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, clusterID, nodeID string) bool {
	t.Helper()

	var stale bool
	err := pool.QueryRow(context.Background(), `
		SELECT stale
		FROM slurm_nodes
		WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND node_id = @node_id`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"cluster_id":  clusterID,
			"node_id":     nodeID,
		}).Scan(&stale)
	if err != nil {
		t.Fatalf("failed to query slurm node stale state: %v", err)
	}
	return stale
}

func countSlurmRowsForTenant(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID) slurmTenantRowCounts {
	t.Helper()

	var counts slurmTenantRowCounts
	err := pool.QueryRow(context.Background(), `
		SELECT
			(SELECT COUNT(*) FROM slurm_nodes WHERE tenant_uuid = @tenant_uuid),
			(SELECT COUNT(*) FROM slurm_reservations WHERE tenant_uuid = @tenant_uuid),
			(SELECT COUNT(*) FROM slurm_partitions WHERE tenant_uuid = @tenant_uuid),
			(SELECT COUNT(*) FROM slurm_nodes_reservations WHERE tenant_uuid = @tenant_uuid),
			(SELECT COUNT(*) FROM slurm_nodes_partitions WHERE tenant_uuid = @tenant_uuid)`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID},
	).Scan(&counts.nodes, &counts.reservations, &counts.partitions, &counts.nodeReservations, &counts.nodePartitions)
	if err != nil {
		t.Fatalf("failed to count Slurm rows for tenant: %v", err)
	}
	return counts
}

func slurmNodeReasonAndReservationEnd(t *testing.T, pool *pgxpool.Pool, tenantUUID uuid.UUID, clusterID, nodeID, reservationName string) (string, time.Time) {
	t.Helper()

	var reason string
	var endTime time.Time
	err := pool.QueryRow(context.Background(), `
		SELECT n.reason, r.end_time
		FROM slurm_nodes n
		JOIN slurm_reservations r ON r.tenant_uuid = n.tenant_uuid AND r.cluster_id = n.cluster_id
		WHERE n.tenant_uuid = @tenant_uuid
			AND n.cluster_id = @cluster_id
			AND n.node_id = @node_id
			AND r.name = @reservation_name`,
		pgx.NamedArgs{
			"tenant_uuid":      tenantUUID,
			"cluster_id":       clusterID,
			"node_id":          nodeID,
			"reservation_name": reservationName,
		},
	).Scan(&reason, &endTime)
	if err != nil {
		t.Fatalf("failed to query Slurm node and reservation state: %v", err)
	}
	return reason, endTime
}

type hookKnowledgeGraph struct {
	knowledge.Graph
	insert func(ctx context.Context, facts []*knowledge.Fact, opts ...knowledge.InsertOption) (*knowledge.InsertStats, error)
}

func (g *hookKnowledgeGraph) Insert(ctx context.Context, facts []*knowledge.Fact, opts ...knowledge.InsertOption) (*knowledge.InsertStats, error) {
	return g.insert(ctx, facts, opts...)
}

func TestSetSlurmDBCommitsBeforeKnowledgeGraphSync(t *testing.T) {
	pool := dbtest.NewMaestroTestDB(t)
	ctx := tenantcontext.WithTenantUUIDInContext(context.Background(), tenant.DefaultTenantUUID.String())
	sa := &slurmActivities{pool: pool}
	readAt := time.Date(2026, 12, 17, 12, 34, 56, 0, time.UTC)

	var seenBeforeKG bool
	kgErr := errors.New("knowledge graph unavailable")
	writer := &slurmSyncWriter{
		pool: pool,
		kg: &hookKnowledgeGraph{
			Graph: knowledge.NewNoop(),
			insert: func(ctx context.Context, _ []*knowledge.Fact, _ ...knowledge.InsertOption) (*knowledge.InsertStats, error) {
				got, err := sa.getLastUpdateTime(ctx, getLastUpdateTimeArgs{})
				if err != nil {
					t.Errorf("getLastUpdateTime during KG sync: %v", err)
					return nil, err
				}
				seenBeforeKG = got.LastUpdateTime.Equal(readAt)
				return nil, kgErr
			},
		},
	}

	err := writer.setSlurmDB(ctx, SlurmDBRowsContent{
		ClusterID: "cluster-1",
		ReadAt:    readAt,
		NodeRows: []NodeRowContent{{
			ClusterID:     "cluster-1",
			NodeID:        "node-01",
			ScontrolState: []string{"IDLE"},
		}},
	})
	if !errors.Is(err, kgErr) {
		t.Fatalf("setSlurmDB err = %v, want %v", err, kgErr)
	}
	if !seenBeforeKG {
		t.Fatalf("slurm_nodes updated_at=%v was not committed before syncToKnowledgeGraph started", readAt)
	}
}
