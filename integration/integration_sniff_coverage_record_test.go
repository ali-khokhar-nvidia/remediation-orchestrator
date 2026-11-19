// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Drives the real record_sniff_coverage and record_sniff_tick_summary bindings
// from a script into a real database, so the Starlark boundary, the activity
// registration and the store are exercised together. The dispatcher's own use
// of these bindings is covered by the dispatcher tests against the mock
// recorder.
func TestSniffCoverageRecord_ScriptWritesSnapshotAndEvents(t *testing.T) {
	t.Parallel()

	script := `
TICK_AT = "2026-09-08T12:00:00Z"

def record_tick():
    """Record one tick for one test: an eligible node with the registry id the
    dispatcher looked up, a drained node with none, one launch and one
    rejected launch.

    Returns:
        dict, the counts the bindings reported
    """
    events, rows = screentest.record_sniff_coverage(
        "sniff_nccl",
        TICK_AT,
        [
            {"hostname": "node01", "disposition": "eligible", "bucket": "due",
             "datacenter_node_id": "S-node01",
             "latest_verdict": "PASSED", "latest_verdict_at": "2026-09-07T12:00:00Z"},
            {"hostname": "ghost", "disposition": "drained", "bucket": "overdue",
             "eligibility_reason": "DRAIN"},
        ],
        launches = [
            {"hostname": "node01", "workflow_id": "wf-node01", "run_id": "run-node01", "dry_run": True},
            {"hostname": "ghost", "error": "node not current in registry"},
        ],
    )
    tick_event_id = screentest.record_sniff_tick_summary(TICK_AT, {"launched": 1, "failed": 1, "held_back": 0})
    print("record_tick: events=%d rows=%d tick_event_id=%d" % (events, rows, tick_event_id))

register_workflow(record_tick)
`

	env := NewTestEnvironment(t,
		WithScript("sniff_record.star", script),
		WithModuleConfig("screentest", `max_parallel_tests = 2
validation_timeout = "10s"`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
managed_cluster_ids = ["test-cluster"]`),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", `execution_method = "ssh"
default_timeout = "1m"`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
		WithModuleConfig("testing", ``),
	)

	// A script run started over HTTP does not surface the function's return
	// value, so the outcome is asserted from the tables below; the counts the
	// bindings return are pinned by the activity tests in the sniff package.
	run := env.RunWorkflow("sniff_record.star", "record_tick", nil)
	if err := run.Get(context.Background(), nil); err != nil {
		t.Fatalf("record_tick workflow: %v", err)
	}

	type stateRow struct {
		Disposition      string
		Bucket           string
		DatacenterNodeID *string
		LatestVerdict    *string
		LastEventID      *int64
	}
	readState := func(host string) stateRow {
		t.Helper()
		var s stateRow
		if err := env.Pool.QueryRow(t.Context(), `
			SELECT disposition, bucket, datacenter_node_id, latest_verdict, last_event_id
			FROM screentest_sniff_node_test_state WHERE hostname = @host AND test_name = 'sniff_nccl'
		`, pgx.NamedArgs{"host": host}).Scan(&s.Disposition, &s.Bucket, &s.DatacenterNodeID, &s.LatestVerdict, &s.LastEventID); err != nil {
			t.Fatalf("read state for %s: %v", host, err)
		}
		return s
	}
	readEventType := func(id *int64) string {
		t.Helper()
		if id == nil {
			t.Fatal("state row has no last_event_id")
		}
		var eventType string
		if err := env.Pool.QueryRow(t.Context(), `
			SELECT event_type FROM screentest_sniff_dispatcher_events WHERE id = @id
		`, pgx.NamedArgs{"id": *id}).Scan(&eventType); err != nil {
			t.Fatalf("read event %d: %v", *id, err)
		}
		return eventType
	}

	node01 := readState("node01")
	if node01.Disposition != "eligible" || node01.Bucket != "due" ||
		node01.DatacenterNodeID == nil || *node01.DatacenterNodeID != "S-node01" ||
		node01.LatestVerdict == nil || *node01.LatestVerdict != "PASSED" {
		t.Errorf("node01 state = %+v, want eligible/due with the id the script carried and a PASSED verdict", node01)
	}
	if got := readEventType(node01.LastEventID); got != "LAUNCHED" {
		t.Errorf("node01 last event = %s, want LAUNCHED", got)
	}

	ghost := readState("ghost")
	if ghost.Disposition != "drained" || ghost.DatacenterNodeID != nil || ghost.LatestVerdict != nil {
		t.Errorf("ghost state = %+v, want drained with NULL id and no verdict", ghost)
	}
	if got := readEventType(ghost.LastEventID); got != "LAUNCH_FAILED" {
		t.Errorf("ghost last event = %s, want LAUNCH_FAILED", got)
	}

	var tickHostname *string
	var tickWorkflowID string
	if err := env.Pool.QueryRow(t.Context(), `
		SELECT hostname, workflow_id FROM screentest_sniff_dispatcher_events WHERE event_type = 'TICK_SUMMARY'
	`).Scan(&tickHostname, &tickWorkflowID); err != nil {
		t.Fatalf("read tick summary: %v", err)
	}
	if tickHostname != nil {
		t.Errorf("tick summary carries hostname %q, want NULL", *tickHostname)
	}
	// The activity stamps the calling workflow's id, which is the script run.
	if tickWorkflowID != run.GetID() {
		t.Errorf("tick summary workflow_id = %q, want the script workflow %q", tickWorkflowID, run.GetID())
	}
}
