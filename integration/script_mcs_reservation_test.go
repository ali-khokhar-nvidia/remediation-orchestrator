// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"slices"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	mcsrender "github.com/dsx-ai-factory/remediation-orchestrator/mcs/render"
)

const reservationMoveScript = `
def move_batch(node_ids, reservation_name, safe_reservations):
    """Move nodes to a reservation in one batch.

    Args:
        node_ids: list[string], the nodes to move.
        reservation_name: string, the target reservation.
        safe_reservations: list[string], the reservations the nodes may leave.
    """
    slurm.remove_all_and_add_new_reservation_batch(
        node_ids = node_ids,
        reservation_name = reservation_name,
        safe_reservations_to_remove = safe_reservations,
    )

def move_each(node_ids, reservation_name, safe_reservations):
    """Move nodes to a reservation one at a time.

    Args:
        node_ids: list[string], the nodes to move.
        reservation_name: string, the target reservation.
        safe_reservations: list[string], the reservations the nodes may leave.
    """
    for node_id in node_ids:
        slurm.remove_all_and_add_new_reservation(
            node_id = node_id,
            reservation_name = reservation_name,
            safe_reservations_to_remove = safe_reservations,
        )
`

// TestMCSReservationMoveBatchMatchesSingleNodeMove runs the batch and the
// single-node reservation moves on the same cluster state and expects the same
// reservations afterwards.
func TestMCSReservationMoveBatchMatchesSingleNodeMove(t *testing.T) {
	t.Parallel()

	// node-1 also holds old-b, which is not safe to remove. old-inactive has not
	// started, so the module reads it as inactive. node-3 keeps old-a and
	// old-inactive from losing their last node, which Slurm refuses.
	want := map[string][]string{
		"node-1": {"new-reservation", "old-b"},
		"node-2": {"new-reservation"},
		"node-3": {"new-reservation", "old-a", "old-inactive"},
	}
	for _, function := range []string{"move_batch", "move_each"} {
		function := function
		t.Run(function, func(t *testing.T) {
			t.Parallel()

			cluster := mcs.NewClusterState()
			mcsrender.RegisterDefaults(cluster)
			if err := cluster.CloneSlurmState(
				[]mcs.NodeState{{ID: "node-1"}, {ID: "node-2"}, {ID: "node-3"}},
				[]mcs.Reservation{
					{Name: "old-a", Nodes: map[string]bool{"node-1": true, "node-2": true, "node-3": true}},
					{Name: "new-reservation", Nodes: map[string]bool{"node-3": true}},
					{Name: "old-b", Nodes: map[string]bool{"node-1": true}},
					{
						Name:      "old-inactive",
						Nodes:     map[string]bool{"node-1": true, "node-2": true, "node-3": true},
						StartTime: "2099-01-01T00:00:00",
						EndTime:   "2099-01-02T00:00:00",
					},
				},
			); err != nil {
				t.Fatalf("seed Slurm state: %v", err)
			}
			env := newMCSTestEnvironment(t, cluster, WithScript("reservation.star", reservationMoveScript))

			if _, err := ExecuteStarlarkFunction[any](t, env, "reservation.star", function, map[string]any{
				"node_ids":          []string{"node-1", "node-2"},
				"reservation_name":  "new-reservation",
				"safe_reservations": []string{"old-a", "old-inactive"},
			}); err != nil {
				t.Fatalf("%s: %v", function, err)
			}

			for nodeID, reservations := range want {
				node, _ := cluster.GetNode(nodeID)
				if got := mcsrender.SlurmReservations(node); !slices.Equal(got, reservations) {
					t.Errorf("%s reservations = %v, want %v", nodeID, got, reservations)
				}
			}
		})
	}
}
