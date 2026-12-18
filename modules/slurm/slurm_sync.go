// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/crypto/ssh"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	sshmod "github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// slurmSyncActivities groups activities that share SSH and sync-write dependencies,
// registered separately from the main Module to keep Temporal activity scoping narrow.
type slurmSyncActivities struct {
	sshMod *sshmod.Module
	writer *slurmSyncWriter
}

type slurmSyncWriter struct {
	pool                            *pgxpool.Pool
	metrics                         *metrics.Module
	kg                              knowledge.Graph
	multipleReservationMetricConfig MultipleReservationMetricConfig
}

type SlurmDBRowsContent struct {
	ClusterID       string                  `json:"cluster_id"`
	NodeRows        []NodeRowContent        `json:"node_rows"`
	ReservationRows []ReservationRowContent `json:"reservation_rows"`
	PartitionRows   []PartitionRowContent   `json:"partition_rows"`
	ReadAt          time.Time               `json:"read_at"`
} //@name SlurmDBRowsContent

type NodeRowContent struct {
	ClusterID       string    `json:"cluster_id"`
	NodeID          string    `json:"node_id"`
	ScontrolState   []string  `json:"scontrol_state"`
	Partitions      []string  `json:"partitions"`
	Reservations    []string  `json:"reservations"`
	Reason          string    `json:"reason"`
	ReasonSetByUser string    `json:"reason_set_by_user"`
	ReasonChangedAt time.Time `json:"reason_changed_at"`
	LastBusyAt      time.Time `json:"last_busy_at"`
} //@name NodeRowContent

type ReservationRowContent struct {
	ClusterID string    `json:"cluster_id"`
	Name      string    `json:"name"`
	StartTime time.Time `json:"start_time"`
	EndTime   time.Time `json:"end_time"`
	Flags     []string  `json:"flags"`
} //@name ReservationRowContent

type PartitionRowContent struct {
	ClusterID string `json:"cluster_id"`
	Name      string `json:"name"`
} //@name PartitionRowContent

// syncNodesDirect syncs slurm nodes by SSHing directly and running scontrol commands.
func (sm *Module) syncNodesDirect(ctx workflow.Context) error {
	clusterID := sm.GetClusterID()
	node, err := sm.GetScontrolNode(ctx, false)
	if err != nil {
		return fmt.Errorf("failed to get scontrol node: %w", err)
	}
	host, err := sm.ssh.ResolveHostAddress(ctx, node.DatacenterNodeID, node.Hostname, node.IP)
	if err != nil {
		return fmt.Errorf("failed to resolve host address: %w", err)
	}
	_, err = sm.syncClusterDirectFn(ctx, syncClusterDirectArgs{
		Host:                       host,
		ClusterID:                  clusterID,
		ExcludeFromSyncNodeIDRegex: sm.excludeFromSyncNodeIDRegex,
	}).Get(ctx)
	if err != nil {
		return fmt.Errorf("failed to sync cluster %s via direct SSH: %w", clusterID, err)
	}
	return nil
}

// readNodeStatesDirectArgs defines arguments for the direct node-state read activity.
type readNodeStatesDirectArgs struct {
	Host      string `json:"host"`
	ClusterID string `json:"cluster_id"`
	NodeList  string `json:"node_list"`
}

type nodeStateReadback struct {
	States []string `json:"states"`
	Reason string   `json:"reason"`
}

type readNodeStatesDirectResult struct {
	Nodes map[string]nodeStateReadback `json:"nodes"`
}

// readNodeStatesDirectActivity reads states and reasons for a node list over SSH and returns
// only the parsed distillate. Recording raw `scontrol show node --json` stdout in workflow
// history costs 2-4KB per node; this result is ~50B per node, so cohort readbacks stay far
// from Temporal's payload limit at any size.
func (ssa *slurmSyncActivities) readNodeStatesDirectActivity(ctx context.Context, args readNodeStatesDirectArgs) (*readNodeStatesDirectResult, error) {
	result := &readNodeStatesDirectResult{Nodes: map[string]nodeStateReadback{}}
	err := ssa.sshMod.ExecuteWith(ctx, args.Host, args.ClusterID, func(client *ssh.Client) error {
		output, err := runSSHCommand(activity.GetLogger(ctx), client, nodeStatesReadCommand(args.NodeList))
		if err != nil {
			return fmt.Errorf("failed to read node states: %w", err)
		}
		var nodeResp scontrolNodeResponse
		if err := json.Unmarshal(output, &nodeResp); err != nil {
			return fmt.Errorf("failed to parse node JSON: %w", err)
		}
		for _, node := range nodeResp.Nodes {
			result.Nodes[node.Name] = nodeStateReadback{States: node.State, Reason: node.Reason}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func nodeStatesReadCommand(nodeList string) string {
	return fmt.Sprintf("scontrol show node %s --json --future", command.ShellQuote(nodeList))
}

// syncClusterDirectArgs defines arguments for the direct SSH sync activity.
type syncClusterDirectArgs struct {
	Host                       string `json:"host"`
	ClusterID                  string `json:"cluster_id"`
	ExcludeFromSyncNodeIDRegex string `json:"exclude_from_sync_node_id_regex"`
}

// scontrol JSON response structs for direct parsing.
type scontrolNodeResponse struct {
	Nodes []struct {
		Name            string                      `json:"name"`
		Partitions      []string                    `json:"partitions"`
		State           []string                    `json:"state"`
		ReasonChangedAt slurmutil.SecondsSinceEpoch `json:"reason_changed_at"`
		Reason          string                      `json:"reason"`
		LastBusy        slurmutil.SecondsSinceEpoch `json:"last_busy"`
	} `json:"nodes"`
}

type scontrolReservationResponse struct {
	Reservations []struct {
		Name      string                      `json:"name"`
		NodeList  string                      `json:"node_list"`
		StartTime slurmutil.SecondsSinceEpoch `json:"start_time"`
		EndTime   slurmutil.SecondsSinceEpoch `json:"end_time"`
		Flags     []string                    `json:"flags"`
	} `json:"reservations"`
}

type scontrolPartitionResponse struct {
	Partitions []struct {
		Name string `json:"name"`
	} `json:"partitions"`
}

// runSSHCommand executes a command on the remote host via SSH and returns stdout.
func runSSHCommand(logger log.Logger, client *ssh.Client, cmd string) ([]byte, error) {
	session, err := client.NewSession()
	if err != nil {
		return nil, fmt.Errorf("failed to create SSH session: %w", err)
	}
	defer session.Close()

	var stderrBuf strings.Builder
	session.Stderr = &stderrBuf

	// Compress large Slurm inventories before transferring them over SSH.
	cmd = "bash -o pipefail -c " + command.ShellQuote(cmd+" | gzip -c")
	logger.Info("Executing Slurm SSH command", "command", cmd)
	output, err := session.Output(cmd)
	if err != nil {
		return nil, fmt.Errorf("command %q failed (stderr: %s): %w", cmd, stderrBuf.String(), err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(output))
	if err != nil {
		return nil, fmt.Errorf("failed to open gzip output of command %q: %w", cmd, err)
	}
	defer reader.Close()
	output, err = io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to decompress output of command %q: %w", cmd, err)
	}
	return output, nil
}

// syncClusterDirectActivity performs direct SSH sync: runs scontrol commands,
// parses output locally, and writes to the DB.
func (ssa *slurmSyncActivities) syncClusterDirectActivity(ctx context.Context, args syncClusterDirectArgs) (*struct{}, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("Starting direct SSH sync activity", "host", args.Host, "clusterID", args.ClusterID)

	err := ssa.sshMod.ExecuteWith(ctx, args.Host, args.ClusterID, func(client *ssh.Client) error {
		// Heartbeat goroutine
		heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
		defer cancelHeartbeat()
		go func() {
			ticker := time.NewTicker(1 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					activity.RecordHeartbeat(ctx, nil)
				case <-heartbeatCtx.Done():
					return
				case <-ctx.Done():
					return
				}
			}
		}()

		// Stamp the rows with the database time before reading, so a wait that
		// began after this read does not end on its rows.
		rows, err := ssa.writer.pool.Query(ctx, `SELECT now()`)
		if err != nil {
			return fmt.Errorf("failed to read the database time: %w", err)
		}
		readAt, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[time.Time])
		if err != nil {
			return fmt.Errorf("failed to read the database time: %w", err)
		}

		// Run scontrol commands
		nodeOutput, err := runSSHCommand(logger, client, "scontrol show node --json --future")
		if err != nil {
			return fmt.Errorf("failed to get node info: %w", err)
		}
		reservationOutput, err := runSSHCommand(logger, client, "scontrol show reservation --json")
		if err != nil {
			return fmt.Errorf("failed to get reservations: %w", err)
		}
		partitionOutput, err := runSSHCommand(logger, client, "scontrol show partitions --json")
		if err != nil {
			return fmt.Errorf("failed to get partitions: %w", err)
		}

		// Parse JSON responses
		var nodeResp scontrolNodeResponse
		err = json.Unmarshal(nodeOutput, &nodeResp)
		if err != nil {
			return fmt.Errorf("failed to parse node JSON: %w", err)
		}
		var reservationResp scontrolReservationResponse
		err = json.Unmarshal(reservationOutput, &reservationResp)
		if err != nil {
			return fmt.Errorf("failed to parse reservation JSON: %w", err)
		}
		var partitionResp scontrolPartitionResponse
		err = json.Unmarshal(partitionOutput, &partitionResp)
		if err != nil {
			return fmt.Errorf("failed to parse partition JSON: %w", err)
		}

		// Build reservation rows and node->reservations map using local expansion
		nodeReservations := map[string][]string{}
		var reservationRows []ReservationRowContent
		for _, res := range reservationResp.Reservations {
			reservationRows = append(reservationRows, ReservationRowContent{
				ClusterID: args.ClusterID,
				Name:      res.Name,
				StartTime: time.Unix(res.StartTime.Number, 0),
				EndTime:   time.Unix(res.EndTime.Number, 0),
				Flags:     res.Flags,
			})
			if res.NodeList == "" || res.NodeList == "(null)" {
				continue
			}
			nodeIter, iterErr := slurmutil.EnumerateNodeList(res.NodeList)
			if iterErr != nil {
				return fmt.Errorf("failed to expand node list for reservation %s: %w", res.Name, iterErr)
			}
			for h := range nodeIter {
				nodeReservations[h] = append(nodeReservations[h], res.Name)
			}
		}

		// Compile exclude regex
		var excludeRegex *regexp.Regexp
		if args.ExcludeFromSyncNodeIDRegex != "" {
			excludeRegex, err = regexp.Compile(args.ExcludeFromSyncNodeIDRegex)
			if err != nil {
				return fmt.Errorf("failed to compile exclude regex: %w", err)
			}
		}

		// Build node rows
		var nodeRows []NodeRowContent
		for _, n := range nodeResp.Nodes {
			if excludeRegex != nil && excludeRegex.MatchString(n.Name) {
				continue
			}
			reservations := nodeReservations[n.Name]
			sort.Strings(reservations)
			partitions := make([]string, len(n.Partitions))
			copy(partitions, n.Partitions)
			sort.Strings(partitions)

			var reasonChangedAt time.Time
			if n.ReasonChangedAt.Set && !n.ReasonChangedAt.Infinite {
				reasonChangedAt = time.Unix(n.ReasonChangedAt.Number, 0)
			}
			var lastBusy time.Time
			if n.LastBusy.Set && !n.LastBusy.Infinite {
				lastBusy = time.Unix(n.LastBusy.Number, 0)
			}

			nodeRows = append(nodeRows, NodeRowContent{
				ClusterID:       args.ClusterID,
				NodeID:          n.Name,
				ScontrolState:   n.State,
				Partitions:      partitions,
				Reservations:    reservations,
				Reason:          n.Reason,
				ReasonChangedAt: reasonChangedAt,
				LastBusyAt:      lastBusy,
			})
		}
		sort.Slice(nodeRows, func(i, j int) bool {
			return nodeRows[i].NodeID < nodeRows[j].NodeID
		})
		sort.Slice(reservationRows, func(i, j int) bool {
			return reservationRows[i].Name < reservationRows[j].Name
		})

		// Build partition rows
		var partitionRows []PartitionRowContent
		for _, p := range partitionResp.Partitions {
			partitionRows = append(partitionRows, PartitionRowContent{
				ClusterID: args.ClusterID,
				Name:      p.Name,
			})
		}
		sort.Slice(partitionRows, func(i, j int) bool {
			return partitionRows[i].Name < partitionRows[j].Name
		})

		rowContents := SlurmDBRowsContent{
			ClusterID:       args.ClusterID,
			NodeRows:        nodeRows,
			ReservationRows: reservationRows,
			PartitionRows:   partitionRows,
			ReadAt:          readAt,
		}

		if err := ssa.writer.setSlurmDB(ctx, rowContents); err != nil {
			return fmt.Errorf("failed to set slurm DB: %w", err)
		}

		logger.Info("Direct SSH sync completed successfully", "host", args.Host, "clusterID", args.ClusterID, "nodes", len(nodeRows))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &struct{}{}, nil
}

func getTimeOrMaxIfUninitialized(t time.Time) time.Time {
	if t.IsZero() {
		return time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	}
	return t
}

// SetSlurmDB keeps sync and tests on the same transactional write path.
func SetSlurmDB(ctx context.Context, pool *pgxpool.Pool, rowContents SlurmDBRowsContent) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := setSlurmDBTx(ctx, tx, rowContents); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

func setSlurmDBTx(ctx context.Context, tx pgx.Tx, rowContents SlurmDBRowsContent) error {
	var err error
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// Rows carry the time Slurm was read, not written, so a wait that began
	// after the read is not ended by this write, and a node marked stale after
	// the read stays stale. Callers that do not read Slurm, such as seeds,
	// stamp the write time.
	readAt := rowContents.ReadAt
	if readAt.IsZero() {
		var rows pgx.Rows
		if rows, err = tx.Query(ctx, `SELECT now()`); err != nil {
			return fmt.Errorf("failed to read the database time: %w", err)
		}
		if readAt, err = pgx.CollectExactlyOneRow(rows, pgx.RowTo[time.Time]); err != nil {
			return fmt.Errorf("failed to read the database time: %w", err)
		}
	}

	for _, partition := range rowContents.PartitionRows {
		_, err = tx.Exec(ctx, `
            INSERT INTO slurm_partitions (tenant_uuid, cluster_id, name, updated_at)
            VALUES (@tenant_uuid, @cluster_id, @name, @read_at)
            ON CONFLICT (tenant_uuid, cluster_id, name) DO UPDATE SET
				updated_at = @read_at`,
			pgx.NamedArgs{
				"tenant_uuid": tenantUUID,
				"read_at":     readAt,
				"cluster_id":  partition.ClusterID,
				"name":        partition.Name,
			})
		if err != nil {
			return fmt.Errorf("failed to upsert partition %s in cluster %s: %w", partition.Name, partition.ClusterID, err)
		}
	}

	for _, reservation := range rowContents.ReservationRows {
		flags := reservation.Flags
		_, err = tx.Exec(ctx, `
            INSERT INTO slurm_reservations (tenant_uuid, cluster_id, name, start_time, end_time, flags, updated_at)
            VALUES (@tenant_uuid, @cluster_id, @name, @start_time, @end_time, COALESCE(@flags, ARRAY[]::text[]), @read_at)
            ON CONFLICT (tenant_uuid, cluster_id, name) DO UPDATE SET
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time,
                flags = EXCLUDED.flags,
				updated_at = @read_at`,
			pgx.NamedArgs{
				"tenant_uuid": tenantUUID,
				"read_at":     readAt,
				"cluster_id":  reservation.ClusterID,
				"name":        reservation.Name,
				"start_time":  reservation.StartTime,
				"end_time":    getTimeOrMaxIfUninitialized(reservation.EndTime),
				"flags":       flags,
			})
		if err != nil {
			return fmt.Errorf("failed to upsert reservation %s in cluster %s: %w", reservation.Name, reservation.ClusterID, err)
		}
	}

	// Staging the nodes and upserting each table from the stage takes the same
	// few round trips at any cluster size.
	_, err = tx.Exec(ctx, `
		CREATE TEMP TABLE slurm_nodes_sync (
			cluster_id text,
			node_id text,
			scontrol_state text[],
			reason text,
			reason_set_by_user text,
			reason_changed_at timestamptz,
			last_busy_at timestamptz,
			reservations text[],
			partitions text[]
		) ON COMMIT DROP`)
	if err != nil {
		return fmt.Errorf("failed to create node sync staging table: %w", err)
	}

	if len(rowContents.NodeRows) > 0 {
		_, err = tx.CopyFrom(ctx,
			pgx.Identifier{"slurm_nodes_sync"},
			[]string{
				"cluster_id", "node_id", "scontrol_state", "reason", "reason_set_by_user",
				"reason_changed_at", "last_busy_at", "reservations", "partitions",
			},
			pgx.CopyFromSlice(len(rowContents.NodeRows), func(i int) ([]any, error) {
				node := rowContents.NodeRows[i]
				return []any{
					node.ClusterID, node.NodeID, node.ScontrolState, node.Reason, node.ReasonSetByUser,
					node.ReasonChangedAt, node.LastBusyAt, node.Reservations, node.Partitions,
				}, nil
			}),
		)
		if err != nil {
			return fmt.Errorf("failed to copy nodes into sync staging table: %w", err)
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, reason, reason_set_by_user, reason_changed_at, stale, updated_at, last_busy_at)
		SELECT @tenant_uuid, staged.cluster_id, staged.node_id, staged.scontrol_state, staged.reason, staged.reason_set_by_user, staged.reason_changed_at, false, @read_at, staged.last_busy_at
		FROM slurm_nodes_sync AS staged
		ON CONFLICT (tenant_uuid, cluster_id, node_id) DO UPDATE SET
			scontrol_state = EXCLUDED.scontrol_state,
			reason = EXCLUDED.reason,
			reason_set_by_user = EXCLUDED.reason_set_by_user,
			reason_changed_at = EXCLUDED.reason_changed_at,
			stale = slurm_nodes.stale AND COALESCE(slurm_nodes.stale_at >= @read_at, false),
			updated_at = @read_at,
			last_busy_at = EXCLUDED.last_busy_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
		})
	if err != nil {
		return fmt.Errorf("failed to upsert nodes: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO slurm_nodes_reservations (tenant_uuid, cluster_id, node_id, reservation_name, updated_at)
		SELECT @tenant_uuid, staged.cluster_id, staged.node_id, reservation_name, @read_at
		FROM slurm_nodes_sync AS staged
		CROSS JOIN LATERAL unnest(staged.reservations) AS reservation_name
		ON CONFLICT (tenant_uuid, cluster_id, node_id, reservation_name) DO UPDATE SET
			updated_at = @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
		})
	if err != nil {
		return fmt.Errorf("failed to add node reservations: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO slurm_nodes_partitions (tenant_uuid, cluster_id, node_id, partition_name, updated_at)
		SELECT @tenant_uuid, staged.cluster_id, staged.node_id, partition_name, @read_at
		FROM slurm_nodes_sync AS staged
		CROSS JOIN LATERAL unnest(staged.partitions) AS partition_name
		ON CONFLICT (tenant_uuid, cluster_id, node_id, partition_name) DO UPDATE SET
			updated_at = @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
		})
	if err != nil {
		return fmt.Errorf("failed to add node partitions: %w", err)
	}

	// Every row this write kept carries readAt, so older rows are the ones Slurm no longer reports.
	_, err = tx.Exec(ctx, `DELETE FROM slurm_nodes_reservations WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND updated_at < @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
			"cluster_id":  rowContents.ClusterID,
		})
	if err != nil {
		return fmt.Errorf("failed to delete old rows from slurm_nodes_reservations: %w", err)
	}

	_, err = tx.Exec(ctx, `DELETE FROM slurm_nodes_partitions WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND updated_at < @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
			"cluster_id":  rowContents.ClusterID,
		})
	if err != nil {
		return fmt.Errorf("failed to delete old rows from slurm_nodes_partitions: %w", err)
	}

	_, err = tx.Exec(ctx, `DELETE FROM slurm_partitions WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND updated_at < @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
			"cluster_id":  rowContents.ClusterID,
		})
	if err != nil {
		return fmt.Errorf("failed to delete old rows from slurm_partitions: %w", err)
	}

	_, err = tx.Exec(ctx, `DELETE FROM slurm_reservations WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND updated_at < @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
			"cluster_id":  rowContents.ClusterID,
		})
	if err != nil {
		return fmt.Errorf("failed to delete old rows from slurm_reservations: %w", err)
	}

	_, err = tx.Exec(ctx, `DELETE FROM slurm_nodes WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id AND updated_at < @read_at`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"read_at":     readAt,
			"cluster_id":  rowContents.ClusterID,
		})
	if err != nil {
		return fmt.Errorf("failed to delete old rows from slurm_nodes: %w", err)
	}

	if err := deleteStaleClusterRows(ctx, tx, rowContents.ClusterID); err != nil {
		return fmt.Errorf("failed to delete stale cluster_id rows: %w", err)
	}

	return nil
}

func (sw *slurmSyncWriter) setSlurmDB(ctx context.Context, rowContents SlurmDBRowsContent) error {
	tx, err := sw.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := setSlurmDBTx(ctx, tx, rowContents); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	// Knowledge graph writes use their own pool connections outside tx, so run
	// them after commit to expose the fresh Slurm snapshot to waiters promptly
	// and avoid holding two pool connections at once.
	if err := sw.syncToKnowledgeGraph(ctx, rowContents); err != nil {
		return fmt.Errorf("failed to sync to knowledge graph: %w", err)
	}

	if sw.metrics != nil {
		metricAttributes := map[string]string{
			"cluster_id": rowContents.ClusterID,
		}
		sw.metrics.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:       MetricSlurmSyncedNodes,
			GaugeValue:      int64(len(rowContents.NodeRows)),
			AttributeValues: metricAttributes,
		})
		sw.metrics.SetIntGauge(ctx, metrics.SetIntGaugeArgs{
			GaugeName:       MetricSlurmMultipleReservationNodes,
			GaugeValue:      countMultipleReservationNodes(rowContents, time.Now(), sw.multipleReservationMetricConfig),
			AttributeValues: metricAttributes,
		})
	}

	return nil
}

func deleteStaleClusterRows(ctx context.Context, tx pgx.Tx, clusterID string) error {
	// Empty would match every row; skip rather than wipe all clusters. Test
	// fixtures rely on this to seed multi-cluster state in one write.
	if clusterID == "" {
		return nil
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	for _, table := range []string{"slurm_nodes_reservations", "slurm_nodes_partitions", "slurm_nodes", "slurm_reservations", "slurm_partitions"} {
		_, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE tenant_uuid = @tenant_uuid AND cluster_id != @cluster_id`, table),
			pgx.NamedArgs{
				"tenant_uuid": tenantUUID,
				"cluster_id":  clusterID,
			})
		if err != nil {
			return fmt.Errorf("failed to delete stale cluster_id rows from %s: %w", table, err)
		}
	}

	return nil
}

func (sw *slurmSyncWriter) syncToKnowledgeGraph(ctx context.Context, rowContents SlurmDBRowsContent) error {
	if sw.kg == nil {
		return nil
	}

	facts := make([]*knowledge.Fact, 0, len(rowContents.NodeRows))
	for _, node := range rowContents.NodeRows {
		facts = append(facts, slurmKnowledgeGraphFact(slurmKnowledgeGraphNode{
			nodeID:          node.NodeID,
			states:          node.ScontrolState,
			reason:          node.Reason,
			reasonSetByUser: node.ReasonSetByUser,
			reservations:    node.Reservations,
		}))
	}
	_, err := sw.kg.Insert(ctx, facts, knowledge.WithFullSnapshotSystem(slurmKnowledgeGraphSystem))
	return err
}
