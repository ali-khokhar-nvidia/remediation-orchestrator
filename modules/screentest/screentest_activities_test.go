// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestFormatFailureSummaryMessage(t *testing.T) {
	raw := []byte(`[
		{"reason":"GPU diagnostics failed","nodes":["node-001","node-002"]},
		{"reason":"Network bandwidth below threshold","nodes":["node-003"]}
	]`)
	rawFromTracker := []byte(`[{"Reason":"SNST validation failed","Nodes":["node-001"]}]`)

	tests := []struct {
		name     string
		raw      []byte
		hostname string
		want     string
		wantErr  bool
	}{
		{
			name: "all summaries include counts",
			raw:  raw,
			want: "2 failed: GPU diagnostics failed; 1 failed: Network bandwidth below threshold",
		},
		{
			name:     "hostname returns reason only",
			raw:      raw,
			hostname: "node-001",
			want:     "GPU diagnostics failed",
		},
		{
			name:     "tracker field names are accepted",
			raw:      rawFromTracker,
			hostname: "node-001",
			want:     "SNST validation failed",
		},
		{
			name:     "hostname not in summary returns empty",
			raw:      raw,
			hostname: "node-999",
			want:     "",
		},
		{
			name: "empty summary returns empty",
			raw:  nil,
			want: "",
		},
		{
			name:    "invalid JSON returns error",
			raw:     []byte(`not-json`),
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := formatFailureSummaryMessage(tc.raw, tc.hostname)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("formatFailureSummaryMessage() failed: %v", err)
			}
			if got != tc.want {
				t.Fatalf("message = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParsedFailureMessagesFromReports(t *testing.T) {
	step := "dcgm"
	failureWithStep := &results.ScreentestTestFailure{}
	failureWithStep.TestStep = &step
	failureWithStep.ErrorMessage = "rx_bits_per_second too low"
	failureWithoutStep := &results.ScreentestTestFailure{}
	failureWithoutStep.ErrorMessage = "rx_bits_per_second too low"

	reports := []*results.ScreenTestRunOutputReport{
		{
			TestName:      "nccl",
			Status:        results.StatusFailed,
			FailureReason: "NCCL bandwidth below threshold",
			Failures: []*results.ScreentestTestFailure{
				failureWithStep,
				failureWithoutStep,
			},
		},
		{
			TestName:      "cublas",
			Status:        results.StatusFailed,
			HostStatus:    results.StatusPassed,
			FailureReason: "should be skipped for passed host",
		},
		{
			TestName:   "empty",
			Status:     results.StatusFailed,
			HostStatus: results.StatusFailed,
		},
	}

	got := parsedFailureMessagesFromReports(reports)
	want := []string{"nccl: dcgm: rx_bits_per_second too low; rx_bits_per_second too low; NCCL bandwidth below threshold"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parsedFailureMessagesFromReports() = %#v, want %#v", got, want)
	}
}

func TestHistoryEventMessages(t *testing.T) {
	hostA := "node-a"
	event := &history.ScreenTestHistory{
		Hostname: &hostA,
		Tags: map[string]string{
			"reason": " node failed validator ; node failed validator ",
			"error":  "runtime error",
		},
	}

	got := historyEventMessages(event)
	want := []string{"node failed validator", "runtime error"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("historyEventMessages() = %#v, want %#v", got, want)
	}
	if got, want := historyEventMessageSource(event), "history_tags_reason_error"; got != want {
		t.Fatalf("historyEventMessageSource() = %q, want %q", got, want)
	}

	event.Tags["error"] = "node failed validator"
	if got, want := historyEventMessageSource(event), "history_tags_reason"; got != want {
		t.Fatalf("historyEventMessageSource() = %q, want %q", got, want)
	}
}

func TestFailureMessageEventsFiltersByDatacenterNodeID(t *testing.T) {
	hostA := "node-a"
	hostB := "node-b"
	nodeIDA := "serial-a"
	nodeIDB := "serial-b"
	events := map[string]*history.ScreenTestHistory{
		hostB: {
			Hostname:         &hostB,
			DatacenterNodeID: &nodeIDB,
		},
		hostA: {
			Hostname:         &hostA,
			DatacenterNodeID: &nodeIDA,
		},
	}

	filtered := failureMessageEvents(events, nodeIDB)
	if len(filtered) != 1 || ptrToString(filtered[0].DatacenterNodeID) != nodeIDB {
		t.Fatalf("failureMessageEvents(filtered) = %#v, want only %q", filtered, nodeIDB)
	}

	all := failureMessageEvents(events, "")
	if len(all) != 2 {
		t.Fatalf("failureMessageEvents(all) returned %d events, want 2", len(all))
	}
	if got, want := ptrToString(all[0].DatacenterNodeID), nodeIDA; got != want {
		t.Fatalf("first event datacenter_node_id = %q, want %q", got, want)
	}
	if got, want := ptrToString(all[1].DatacenterNodeID), nodeIDB; got != want {
		t.Fatalf("second event datacenter_node_id = %q, want %q", got, want)
	}
}

func TestParsedFailureReportsForDatacenterNodeID(t *testing.T) {
	reports := []*results.ScreenTestRunOutputReport{
		{
			DatacenterNodeID: "serial-a",
			FailureReason:    "matching report",
		},
		{
			DatacenterNodeID: "serial-b",
			FailureReason:    "wrong hardware",
		},
		{
			FailureReason: "legacy report without datacenter node ID",
		},
		nil,
	}

	got := parsedFailureReportsForDatacenterNodeID(reports, "serial-a")
	if len(got) != 2 {
		t.Fatalf("filtered reports length = %d, want 2", len(got))
	}
	if got[0].FailureReason != "matching report" {
		t.Fatalf("first report = %q, want matching report", got[0].FailureReason)
	}
	if got[1].FailureReason != "legacy report without datacenter node ID" {
		t.Fatalf("second report = %q, want legacy report without datacenter node ID", got[1].FailureReason)
	}
}

func TestTruncateFailureMessage(t *testing.T) {
	message := strings.Repeat("x", failureMessageMaxBytes+10)
	got, truncated, originalBytes := truncateFailureMessage(message)
	if !truncated {
		t.Fatal("truncateFailureMessage() truncated = false, want true")
	}
	if originalBytes != len(message) {
		t.Fatalf("originalBytes = %d, want %d", originalBytes, len(message))
	}
	if len(got) > failureMessageMaxBytes {
		t.Fatalf("truncated message length = %d, want <= %d", len(got), failureMessageMaxBytes)
	}
	if !strings.HasSuffix(got, failureMessageTruncatedSuffix) {
		t.Fatalf("truncated message %q does not have suffix %q", got, failureMessageTruncatedSuffix)
	}
}

func TestFailureMessageResultOutputGuard(t *testing.T) {
	messages := map[string]*ScreenTestFailureMessage{}
	outputBytes := 0
	omittedMessageCount := 0
	for i := 0; i < 100; i++ {
		entry := &ScreenTestFailureMessage{
			DatacenterNodeID: fmt.Sprintf("serial-%03d", i),
			Message:          strings.Repeat("x", failureMessageMaxBytes),
		}
		if !addFailureMessageEntry(messages, entry, &outputBytes) {
			omittedMessageCount++
		}
	}
	if omittedMessageCount == 0 {
		t.Fatal("output guard omitted 0 messages, want at least one omitted message")
	}
	if outputBytes > failureMessageResultMaxBytes {
		t.Fatalf("outputBytes = %d, want <= %d", outputBytes, failureMessageResultMaxBytes)
	}

	markFailureMessageResultTruncated(messages, omittedMessageCount)
	for key, entry := range messages {
		if !entry.OutputTruncated {
			t.Fatalf("entry %q OutputTruncated = false, want true", key)
		}
		if entry.OmittedMessageCount != omittedMessageCount {
			t.Fatalf("entry %q OmittedMessageCount = %d, want %d", key, entry.OmittedMessageCount, omittedMessageCount)
		}
	}
}

func setupGetStatusV2TestModule(t *testing.T, nr *mockNodeRegistryProvider, captured *[]string) (*Module, *testsuite.TestWorkflowEnvironment) {
	t.Helper()
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	mockW := worker.NewMockWorker()

	eventsActivity := func(_ context.Context, args history.GetHistoryEventsByDatacenterNodeIDsArgs) (*history.GetHistoryEventsByDatacenterNodeIDsResult, error) {
		*captured = append([]string(nil), args.DatacenterNodeIDs...)
		return &history.GetHistoryEventsByDatacenterNodeIDsResult{
			Statuses: map[string][]*history.ScreenTestHistory{},
		}, nil
	}

	m := &Module{nodeRegistryProvider: nr}
	m.getHistoryEventsByDatacenterNodeIDsFn = temporalutil.RegisterActivity(
		mockW, "screentest", "get_history_events_by_datacenter_node_ids",
		eventsActivity, temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(eventsActivity, activity.RegisterOptions{
		Name: "screentest/get_history_events_by_datacenter_node_ids",
	})
	return m, env
}

func runGetStatusV2(t *testing.T, env *testsuite.TestWorkflowEnvironment, m *Module, nodes []string) {
	t.Helper()
	wf := func(ctx workflow.Context) error {
		_, err := m.getStatusByHostnameV2(ctx, "screen_test_v2.star", "mnst_phase", nodes, nil, 0, false, "", "")
		return err
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestGetStatusByHostnameV2_UsesOnlyCurrentDatacenterNodeIDs(t *testing.T) {
	nr := newMockNodeRegistryProvider()
	for i := 1; i <= 8; i++ {
		nr.AddNodeWithSync("cluster-1", "host-1", fmt.Sprintf("aaa-stale-%02d", i), noderegistry.SyncStatusStale)
	}
	for _, hostname := range []string{"host-1", "host-2", "host-3", "host-4", "host-5"} {
		nr.AddNodeWithSync("cluster-1", hostname, "zzz-current-"+hostname, noderegistry.SyncStatusCurrent)
	}
	nr.AddNodeWithSync("cluster-1", "host-stale-only", "yyy-stale-only", noderegistry.SyncStatusStale)

	var captured []string
	m, env := setupGetStatusV2TestModule(t, nr, &captured)

	runGetStatusV2(t, env, m, []string{
		"host-1",
		"host-2",
		"host-3",
		"host-4",
		"host-5",
		"host-stale-only",
	})

	want := []string{
		"zzz-current-host-1",
		"zzz-current-host-2",
		"zzz-current-host-3",
		"zzz-current-host-4",
		"zzz-current-host-5",
	}
	if !reflect.DeepEqual(captured, want) {
		t.Errorf("expected events activity to query DatacenterNodeIDs=%v, got %v", want, captured)
	}
}

func TestGetStatusByHostnameV2_SkipsHostnameWithOnlyStaleRow(t *testing.T) {
	nr := newMockNodeRegistryProvider().
		AddNodeWithSync("cluster-1", "host-1", "dcn-stale", noderegistry.SyncStatusStale)

	var captured []string
	m, env := setupGetStatusV2TestModule(t, nr, &captured)

	runGetStatusV2(t, env, m, []string{"host-1"})

	if len(captured) != 0 {
		t.Errorf("expected events activity to be called with no DatacenterNodeIDs (hostname has no current row), got %v", captured)
	}
}

// Resolution prefers a current registry row, use the most fresh stale row when a hostname
// has no current row (the registry sync transiently marks every node stale).
func TestResolveDatacenterNodeIDsForHistory_UseStaleWhenNoCurrentRow(t *testing.T) {
	nr := newMockNodeRegistryProvider()
	// host-1: a current row must win over leftover stale rows (hardware swap).
	for i := 1; i <= 8; i++ {
		nr.AddNodeWithSync("cluster-1", "host-1", fmt.Sprintf("aaa-stale-%02d", i), noderegistry.SyncStatusStale)
	}
	for _, hostname := range []string{"host-1", "host-2", "host-3", "host-4", "host-5"} {
		nr.AddNodeWithSync("cluster-1", hostname, "zzz-current-"+hostname, noderegistry.SyncStatusCurrent)
	}
	// host-stale-only: no current row, so resolution falls back to the latest stale row even
	// though datacenter_node_id ordering puts the older row first.
	olderSync := time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC)
	newerSync := olderSync.Add(time.Hour)
	nr.AddNodeWithSync("cluster-1", "host-stale-only", "aaa-older-stale", noderegistry.SyncStatusStale)
	nr.nodes["cluster-1/host-stale-only/aaa-older-stale"].Sync.LastSyncedAt = &olderSync
	nr.AddNodeWithSync("cluster-1", "host-stale-only", "zzz-newer-stale", noderegistry.SyncStatusStale)
	nr.nodes["cluster-1/host-stale-only/zzz-newer-stale"].Sync.LastSyncedAt = &newerSync

	m := &Module{nodeRegistryProvider: nr}
	got, err := m.resolveDatacenterNodeIDsForHistory(context.Background(), []string{
		"host-1",
		"host-2",
		"host-3",
		"host-4",
		"host-5",
		"host-stale-only",
	})
	if err != nil {
		t.Fatalf("resolveDatacenterNodeIDsForHistory failed: %v", err)
	}

	want := map[string]string{
		"host-1":          "zzz-current-host-1",
		"host-2":          "zzz-current-host-2",
		"host-3":          "zzz-current-host-3",
		"host-4":          "zzz-current-host-4",
		"host-5":          "zzz-current-host-5",
		"host-stale-only": "zzz-newer-stale",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("resolveDatacenterNodeIDsForHistory = %v, want %v", got, want)
	}
}

func TestResolveDatacenterNodeIDForTransition_UsesStaleWhenNoCurrentRow(t *testing.T) {
	nr := newMockNodeRegistryProvider()
	nr.AddNodeWithSync("cluster-1", "host-current", "stale-host-current", noderegistry.SyncStatusStale)
	nr.AddNodeWithSync("cluster-1", "host-current", "current-host-current", noderegistry.SyncStatusCurrent)

	olderSync := time.Date(2026, time.July, 1, 0, 0, 0, 0, time.UTC)
	newerSync := olderSync.Add(time.Hour)
	nr.AddNodeWithSync("cluster-1", "host-stale-only", "older-stale-host-stale-only", noderegistry.SyncStatusStale)
	nr.nodes["cluster-1/host-stale-only/older-stale-host-stale-only"].Sync.LastSyncedAt = &olderSync
	nr.AddNodeWithSync("cluster-1", "host-stale-only", "newer-stale-host-stale-only", noderegistry.SyncStatusStale)
	nr.nodes["cluster-1/host-stale-only/newer-stale-host-stale-only"].Sync.LastSyncedAt = &newerSync

	m := &Module{nodeRegistryProvider: nr}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	workflowFn := func(ctx workflow.Context) (map[string]string, error) {
		currentID, err := m.resolveDatacenterNodeIDForTransition(ctx, "host-current")
		if err != nil {
			return nil, err
		}
		staleID, err := m.resolveDatacenterNodeIDForTransition(ctx, "host-stale-only")
		if err != nil {
			return nil, err
		}
		missingID, err := m.resolveDatacenterNodeIDForTransition(ctx, "host-missing")
		if err != nil {
			return nil, err
		}
		return map[string]string{
			"host-current":    currentID,
			"host-stale-only": staleID,
			"host-missing":    missingID,
		}, nil
	}
	env.RegisterWorkflow(workflowFn)
	env.ExecuteWorkflow(workflowFn)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	var got map[string]string
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatalf("workflow result: %v", err)
	}

	want := map[string]string{
		"host-current":    "current-host-current",
		"host-stale-only": "newer-stale-host-stale-only",
		"host-missing":    "",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resolved ids = %v, want %v", got, want)
	}
}

func TestFetchCandidateNodes(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create test node data
	testNodes := []*slurm.Node{
		{
			ClusterID:          "cluster1",
			NodeID:             "gpu-node-001",
			ScontrolState:      []string{"IDLE"},
			ActiveReservations: []string{"test-reservation"},
			Reason:             "None",
			Stale:              false,
		},
		{
			ClusterID:          "cluster1",
			NodeID:             "gpu-node-002",
			ScontrolState:      []string{"IDLE"},
			ActiveReservations: []string{"test-reservation"},
			Reason:             "None",
			Stale:              false,
		},
		{
			ClusterID:     "cluster1",
			NodeID:        "cpu-node-001",
			ScontrolState: []string{"ALLOCATED"},
			Reason:        "None",
			Stale:         false,
		},
		{
			ClusterID:     "cluster1",
			NodeID:        "node-rack72-001",
			ScontrolState: []string{"IDLE"},
			Reason:        "None",
			Stale:         false,
		},
		{
			ClusterID:     "cluster1",
			NodeID:        "node-rack73-001",
			ScontrolState: []string{"IDLE"},
			Reason:        "None",
			Stale:         false,
		},
		{
			ClusterID:     "cluster1",
			NodeID:        "node-rack74-001",
			ScontrolState: []string{"DOWN"},
			Reason:        "Hardware failure",
			Stale:         false,
		},
		{
			ClusterID:     "cluster1",
			NodeID:        "stale-node",
			ScontrolState: []string{"IDLE"},
			Reason:        "None",
			Stale:         true,
		},
		{
			ClusterID:     "cluster2",
			NodeID:        "cluster2-node-001",
			ScontrolState: []string{"IDLE"},
			Reason:        "None",
			Stale:         false,
		},
		{
			ClusterID:     "cluster2",
			NodeID:        "cluster2-node-002",
			ScontrolState: []string{"IDLE"},
			Reason:        "None",
			Stale:         false,
		},
	}

	// Base population for regex-filter cases: the Slurm fetch-all default is
	// gone, so regex tests select every test node explicitly and resolve it
	// through the registry.
	allHostnames := []string{
		"gpu-node-001", "gpu-node-002", "cpu-node-001",
		"node-rack72-001", "node-rack73-001", "node-rack74-001",
		"cluster2-node-001", "cluster2-node-002",
	}
	registryWithAllNodes := newMockNodeRegistryProvider()
	for i, h := range allHostnames {
		registryWithAllNodes.AddNode("cluster1", h, fmt.Sprintf("DCID%03d", i))
	}

	tests := []struct {
		name          string
		options       ScreenTestOptions
		mockProvider  *mockSlurmProvider
		mockNR        *mockNodeRegistryProvider
		rejectList    []string
		categoriesOff bool // disable category_selection_enabled (on by default in this table)
		expectedNodes []string
		expectedError string
	}{
		{
			name: "explicit nodes - returns registered nodes",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes: []string{"cpu-node-001", "node-rack72-001", "cluster2-node-001"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNode("cluster1", "cpu-node-001", "DCID001").
				AddNode("cluster1", "node-rack72-001", "DCID002").
				AddNode("cluster2", "cluster2-node-001", "DCID003"),
			expectedNodes: []string{"cpu-node-001", "node-rack72-001", "cluster2-node-001"},
		},
		{
			name: "explicit nodes - duplicate-hostname registry rows are deduplicated",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes: []string{"cpu-node-001", "node-rack72-001"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNode("cluster1", "cpu-node-001", "DCID001").
				AddNode("cluster1", "cpu-node-001", "DCID900").
				AddNode("cluster1", "node-rack72-001", "DCID002"),
			expectedNodes: []string{"cpu-node-001", "node-rack72-001"},
		},
		{
			name: "explicit nodes - unregistered node errors instead of silently shrinking the run",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes: []string{"cpu-node-001", "unknown-node-001"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNode("cluster1", "cpu-node-001", "DCID001"),
			expectedError: "unknown-node-001",
		},
		{
			name: "empty selection - rejected, there is no fetch-all default",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{},
			},
			mockProvider:  &mockSlurmProvider{nodes: testNodes},
			expectedError: "no node selection specified",
		},
		{
			name: "slurm query with reservation filter",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					SlurmReservation: "test-reservation",
				},
			},
			mockProvider: &mockSlurmProvider{nodes: testNodes},
			expectedNodes: []string{
				"gpu-node-001",
				"gpu-node-002",
			},
		},
		{
			name: "slurm query with state filter",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					NodeStates: []string{"IDLE"},
				},
			},
			mockProvider: &mockSlurmProvider{nodes: testNodes},
			expectedNodes: []string{
				"gpu-node-001",
				"gpu-node-002",
				"node-rack72-001",
				"node-rack73-001",
				"cluster2-node-001",
				"cluster2-node-002",
			},
		},
		{
			name: "regex-only selection - rejected, a filter needs a base selection",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					HostnameRegex: "^gpu-.*",
				},
			},
			mockProvider:  &mockSlurmProvider{nodes: testNodes},
			expectedError: "no node selection specified",
		},
		{
			name: "regex filter - simple pattern over explicit nodes",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes: allHostnames,
					HostnameRegex: "^gpu-.*",
				},
			},
			mockNR: registryWithAllNodes,
			expectedNodes: []string{
				"gpu-node-001",
				"gpu-node-002",
			},
		},
		{
			name: "regex filter - invalid pattern",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes: allHostnames,
					HostnameRegex: "[invalid",
				},
			},
			mockNR:        registryWithAllNodes,
			expectedError: "invalid hostname regex",
		},
		{
			name: "regex with capture groups and target groups",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes:   allHostnames,
					HostnameRegex:   `^node-rack(\d+)-.*`,
					RegexGroupIndex: 1,
					TargetGroups:    []string{"72", "73"},
				},
			},
			mockNR: registryWithAllNodes,
			expectedNodes: []string{
				"node-rack72-001",
				"node-rack73-001",
			},
		},
		{
			name: "regex with capture groups but no target groups - matches all",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes:   allHostnames,
					HostnameRegex:   `^node-rack(\d+)-.*`,
					RegexGroupIndex: 1,
				},
			},
			mockNR: registryWithAllNodes,
			expectedNodes: []string{
				"node-rack72-001",
				"node-rack73-001",
				"node-rack74-001",
			},
		},
		{
			name: "combined filters - reservation + regex",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					SlurmReservation: "test-reservation",
					HostnameRegex:    ".*-001$",
				},
			},
			mockProvider: &mockSlurmProvider{nodes: testNodes},
			expectedNodes: []string{
				"gpu-node-001",
			},
		},
		{
			name: "combined filters - state + regex with groups",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					NodeStates:      []string{"IDLE"},
					HostnameRegex:   `^node-rack(\d+)-.*`,
					RegexGroupIndex: 1,
					TargetGroups:    []string{"72"},
				},
			},
			mockProvider: &mockSlurmProvider{nodes: testNodes},
			expectedNodes: []string{
				"node-rack72-001",
			},
		},
		{
			name: "regex with insufficient capture groups",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes:   allHostnames,
					HostnameRegex:   `^gpu-.*`, // No capture groups
					RegexGroupIndex: 1,
					TargetGroups:    []string{"72"},
				},
			},
			mockNR:        registryWithAllNodes,
			expectedNodes: []string{}, // No matches because regex doesn't have capture group 1
		},
		{
			name:    "nil node selection - rejected, there is no fetch-all default",
			options: ScreenTestOptions{
				// NodeSelection is nil
			},
			mockProvider:  &mockSlurmProvider{nodes: testNodes},
			expectedError: "no node selection specified",
		},
		{
			name: "categories and explicit nodes - NodeRegistry intersection",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					Categories:    []string{"compute"},
					ExplicitNodes: []string{"compute-host-001"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNodeWithCategories("compute-host-001", "DCID001", []string{"compute"}).
				AddNodeWithCategories("compute-host-002", "DCID002", []string{"compute"}),
			expectedNodes: []string{"compute-host-001"},
		},
		{
			name: "explicit nodes and slurm reservation - Slurm intersection",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes:    []string{"gpu-node-001"},
					SlurmReservation: "test-reservation",
				},
			},
			mockProvider:  &mockSlurmProvider{nodes: testNodes},
			expectedNodes: []string{"gpu-node-001"},
		},
		{
			name: "explicit nodes and node states - Slurm intersection",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					ExplicitNodes: []string{"gpu-node-001", "cpu-node-001"},
					NodeStates:    []string{"IDLE"},
				},
			},
			mockProvider:  &mockSlurmProvider{nodes: testNodes},
			expectedNodes: []string{"gpu-node-001"}, // cpu-node-001 is ALLOCATED
		},
		{
			name: "mutually exclusive - slurm reservation and categories",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					SlurmReservation: "test-reservation",
					Categories:       []string{"compute"},
				},
			},
			mockProvider:  &mockSlurmProvider{nodes: testNodes},
			expectedError: "mutually exclusive",
		},
		{
			name: "category selection - basic",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					Categories: []string{"compute"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNodeWithCategories("compute-host-001", "DCID001", []string{"compute"}).
				AddNodeWithCategories("storage-host-001", "DCID002", []string{"storage"}),
			expectedNodes: []string{"compute-host-001"},
		},
		{
			name: "category selection - duplicate-hostname registry rows are deduplicated",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					Categories: []string{"compute"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNodeWithCategories("compute-host-001", "DCID001", []string{"compute"}).
				AddNodeWithCategories("compute-host-001", "DCID900", []string{"compute"}),
			expectedNodes: []string{"compute-host-001"},
		},
		{
			name: "category selection - OR logic",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					Categories: []string{"compute", "storage"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNodeWithCategories("compute-host-001", "DCID001", []string{"compute"}).
				AddNodeWithCategories("storage-host-001", "DCID002", []string{"storage"}).
				AddNodeWithCategories("other-host-001", "DCID003", []string{"networking"}),
			expectedNodes: []string{"compute-host-001", "storage-host-001"},
		},
		{
			name: "category selection - reject list match",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					Categories: []string{"rsyslog-agent"},
				},
			},
			mockNR:        newMockNodeRegistryProvider(),
			rejectList:    []string{"*rsyslog*", "*metrics*"},
			expectedError: "not allowed for node selection",
		},
		{
			name: "category selection - rejected when category_selection_enabled is off",
			options: ScreenTestOptions{
				NodeSelection: &NodeSelectionConfig{
					Categories: []string{"compute"},
				},
			},
			mockNR: newMockNodeRegistryProvider().
				AddNodeWithCategories("compute-host-001", "DCID001", []string{"compute"}),
			categoriesOff: true,
			expectedError: "category-based node selection is disabled",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var nrProvider NodeRegistryProvider
			if tc.mockNR != nil {
				nrProvider = tc.mockNR
			}

			module := &Module{
				slurmProvider:            tc.mockProvider,
				nodeRegistryProvider:     nrProvider,
				categoryIgnoreList:       tc.rejectList,
				categorySelectionEnabled: !tc.categoriesOff,
				logger:                   logger,
			}

			ha := &screentestActivities{module: module}

			result, err := ha.fetchCandidateNodes(ctx, fetchCandidateNodesArgs{
				Options: tc.options,
			})

			if tc.expectedError != "" {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tc.expectedError)
					return
				}
				if !strings.Contains(err.Error(), tc.expectedError) {
					t.Errorf("expected error containing %q, got %v", tc.expectedError, err)
				}
				// Every rejected selection is a deterministic user error;
				// Temporal must not retry it.
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != errTypeInvalidNodeSelection || !appErr.NonRetryable() {
					t.Errorf("expected non-retryable %s error, got %v", errTypeInvalidNodeSelection, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if !equalStringSlices(result.Nodes, tc.expectedNodes) {
				t.Errorf("nodes mismatch:\ngot:  %v\nwant: %v", result.Nodes, tc.expectedNodes)
			}
		})
	}
}

func TestFetchCandidateNodes_TooManyExplicitNodes(t *testing.T) {
	hostnames := make([]string, nodeSelectionPageSize+1)
	for i := range hostnames {
		hostnames[i] = fmt.Sprintf("node-%05d", i)
	}
	module := &Module{
		nodeRegistryProvider: newMockNodeRegistryProvider(),
		logger:               slogt.New(t),
	}
	ha := &screentestActivities{module: module}
	_, err := ha.fetchCandidateNodes(t.Context(), fetchCandidateNodesArgs{
		Options: ScreenTestOptions{NodeSelection: &NodeSelectionConfig{ExplicitNodes: hostnames}},
	})
	if err == nil || !strings.Contains(err.Error(), "too many explicit nodes") {
		t.Fatalf("expected too-many-explicit-nodes error, got %v", err)
	}
}

// TestFetchCandidateNodes_ExplicitNodesAtCap pins that a selection of exactly
// nodeSelectionPageSize hostnames resolves. The input and truncation guards
// previously disagreed (> vs >=), so a full page was misreported as truncated.
func TestFetchCandidateNodes_ExplicitNodesAtCap(t *testing.T) {
	nr := newMockNodeRegistryProvider()
	hostnames := make([]string, nodeSelectionPageSize)
	for i := range hostnames {
		hostnames[i] = fmt.Sprintf("node-%05d", i)
		nr.AddNode("", hostnames[i], fmt.Sprintf("DCID%05d", i))
	}
	ha := &screentestActivities{module: &Module{nodeRegistryProvider: nr, logger: slogt.New(t)}}
	result, err := ha.fetchCandidateNodes(t.Context(), fetchCandidateNodesArgs{
		Options: ScreenTestOptions{NodeSelection: &NodeSelectionConfig{ExplicitNodes: hostnames}},
	})
	if err != nil {
		t.Fatalf("expected a selection of exactly the cap to resolve, got %v", err)
	}
	if len(result.Nodes) != nodeSelectionPageSize {
		t.Fatalf("expected %d nodes, got %d", nodeSelectionPageSize, len(result.Nodes))
	}
}

// TestFetchCandidateNodes_MissingHostnames pins that every explicit hostname
// failing the current-sync fetch — absent from the registry or merely lagging
// the latest sync — fails the fetch with a non-retryable selection error that
// names the missing hostnames, capped so a large selection cannot blow up the
// message.
func TestFetchCandidateNodes_MissingHostnames(t *testing.T) {
	fetch := func(t *testing.T, nr *mockNodeRegistryProvider, explicitNodes []string) *temporal.ApplicationError {
		t.Helper()
		ha := &screentestActivities{module: &Module{nodeRegistryProvider: nr, logger: slogt.New(t)}}
		_, err := ha.fetchCandidateNodes(t.Context(), fetchCandidateNodesArgs{
			Options: ScreenTestOptions{NodeSelection: &NodeSelectionConfig{ExplicitNodes: explicitNodes}},
		})
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || appErr.Type() != errTypeInvalidNodeSelection || !appErr.NonRetryable() {
			t.Fatalf("expected non-retryable %s error, got %v", errTypeInvalidNodeSelection, err)
		}
		return appErr
	}

	t.Run("absent and stale hostnames are both reported missing", func(t *testing.T) {
		nr := newMockNodeRegistryProvider().
			AddNode("cluster-1", "good-node", "DCID001").
			AddNodeWithSync("cluster-1", "lagging-node", "DCID002", noderegistry.SyncStatusStale)
		appErr := fetch(t, nr, []string{"good-node", "lagging-node", "absent-node"})
		for _, missing := range []string{"lagging-node", "absent-node"} {
			if !strings.Contains(appErr.Message(), missing) {
				t.Fatalf("expected %q in the error message, got %q", missing, appErr.Message())
			}
		}
		if strings.Contains(appErr.Message(), "good-node") {
			t.Fatalf("resolved hostname must not be reported missing, got %q", appErr.Message())
		}
	})

	t.Run("message caps the listed hostnames", func(t *testing.T) {
		hostnames := make([]string, 25)
		for i := range hostnames {
			hostnames[i] = fmt.Sprintf("absent-node-%02d", i)
		}
		appErr := fetch(t, newMockNodeRegistryProvider(), hostnames)
		if !strings.Contains(appErr.Message(), "and 5 more") {
			t.Fatalf("expected the message to cap the listing with %q, got %q", "and 5 more", appErr.Message())
		}
	})
}

func TestGetTopology(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	// Create test topology data
	testTopology := &topology.Topology{
		Blocks: []*topology.Block{
			topology.NewBlock(1, "block1", "", []string{"gpu-node-001", "gpu-node-002", "gpu-node-003", "gpu-node-004", "gpu-node-005", "gpu-node-006", "gpu-node-007", "gpu-node-008", "gpu-node-009", "gpu-node-010", "gpu-node-011", "gpu-node-012"}),
			topology.NewBlock(2, "block2", "", []string{"gpu-node-013", "gpu-node-014", "gpu-node-015", "gpu-node-016", "gpu-node-017", "gpu-node-018", "gpu-node-019", "gpu-node-020", "gpu-node-021", "gpu-node-022", "gpu-node-023", "gpu-node-024"}),
		},
	}

	tests := []struct {
		name             string
		mockProvider     *mockTopologyProvider
		expectedTopology *topology.Topology
		expectedError    string
	}{
		{
			name:             "successful topology retrieval",
			mockProvider:     &mockTopologyProvider{topology: testTopology},
			expectedTopology: testTopology,
		},
		{
			name:          "errors propagate correctly",
			mockProvider:  &mockTopologyProvider{shouldError: true, errorMessage: "topology fetch failed"},
			expectedError: "topology fetch failed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Create screentest module with the mock provider
			module := &Module{
				topologyProvider: tc.mockProvider,
				logger:           logger,
			}

			ha := &screentestActivities{module: module}

			result, err := ha.getTopology(ctx, getTopologyArgs{})

			if tc.expectedError != "" {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tc.expectedError)
				} else if !strings.Contains(err.Error(), tc.expectedError) {
					t.Errorf("expected error containing %q, got %v", tc.expectedError, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if result.Topology != tc.expectedTopology {
				t.Errorf("topology mismatch:\ngot:  %v\nwant: %v", result.Topology, tc.expectedTopology)
			}
		})
	}
}

func TestGetHostnamesInDomainDomainNamePolicy(t *testing.T) {
	ctx := context.Background()
	testTopology := &topology.Topology{
		Blocks: []*topology.Block{
			topology.NewBlock(1, "block1", "", []string{"gpu-rack-b086-T01", "gpu-rack-b086-T02"}),
		},
	}

	tests := []struct {
		name              string
		provider          *mockTopologyProvider
		requireDomainName bool
		wantHostnames     []string
		wantDomainName    string
		wantErrContains   string
	}{
		{
			name: "domain name optional",
			provider: &mockTopologyProvider{
				topology:                testTopology,
				domainNameNotConfigured: true,
			},
			wantHostnames: []string{"gpu-rack-b086-T01", "gpu-rack-b086-T02"},
		},
		{
			name: "domain name required",
			provider: &mockTopologyProvider{
				topology: testTopology,
				domainNameByHost: map[string]string{
					"gpu-rack-b086-T01": "gpu-rack-b086",
				},
			},
			requireDomainName: true,
			wantHostnames:     []string{"gpu-rack-b086-T01", "gpu-rack-b086-T02"},
			wantDomainName:    "gpu-rack-b086",
		},
		{
			name: "required domain name error propagates",
			provider: &mockTopologyProvider{
				topology:                testTopology,
				domainNameNotConfigured: true,
			},
			requireDomainName: true,
			wantErrContains:   "failed to resolve domain name",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ha := &screentestActivities{module: &Module{
				topologyProvider: tc.provider,
				logger:           slogt.New(t),
			}}

			got, err := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{
				Hostname:          "gpu-rack-b086-T01",
				RequireDomainName: tc.requireDomainName,
			})
			if tc.wantErrContains != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrContains) {
					t.Fatalf("error = %v, want containing %q", err, tc.wantErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("getHostnamesInDomain: %v", err)
			}
			if !reflect.DeepEqual(got.Hostnames, tc.wantHostnames) {
				t.Fatalf("hostnames = %v, want %v", got.Hostnames, tc.wantHostnames)
			}
			if got.DomainName != tc.wantDomainName {
				t.Fatalf("domain_name = %q, want %q", got.DomainName, tc.wantDomainName)
			}
		})
	}
}

func TestUpdateRunNodes(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	// Create a test run to use for successful cases
	testRun := &ScreenTestRun{
		WorkflowID:     "test-workflow-id",
		RunID:          "test-run-id",
		ScriptName:     "test-script",
		EntrypointName: "test-entrypoint",
		NodeSelection: &NodeSelectionConfig{
			ExplicitNodes: []string{"test-node"},
		},
		RequestedBy:      "test-user",
		MaxParallelTests: 1,
		CreatedAt:        time.Now(),
		UpdatedAt:        time.Now(),
	}

	if err := Insert(ctx, db, testRun); err != nil {
		t.Fatalf("failed to insert test run: %v", err)
	}

	tests := []struct {
		name          string
		runID         string
		nodeHostnames []string
		setupFunc     func(t *testing.T) // Optional setup function
		wantErr       bool
		errorContains string
	}{
		{
			name:          "single hostname",
			runID:         testRun.RunID,
			nodeHostnames: []string{"node-001"},
			wantErr:       false,
		},
		{
			name:          "multiple hostnames",
			runID:         testRun.RunID,
			nodeHostnames: []string{"node-002", "node-003", "node-004", "node-005"},
			wantErr:       false,
		},
		{
			name:          "empty hostnames slice",
			runID:         testRun.RunID,
			nodeHostnames: []string{},
			wantErr:       false,
		},
		{
			name:          "non-existent run ID",
			runID:         "non-existent-run-id",
			nodeHostnames: []string{"node-006"},
			wantErr:       true,
			errorContains: "violates foreign key constraint",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create screentest module with test database
			module := &Module{
				pool:   db,
				logger: logger,
			}

			activities := &screentestActivities{module: module}

			t.Cleanup(func() {
				// Clean up the inserted hostnames for the next test iteration
				_, err := db.Exec(ctx, `DELETE FROM screentest_runs_nodes WHERE run_id = $1`, tt.runID)
				if err != nil {
					t.Fatalf("failed to clean up hostnames: %v", err)
				}
			})

			// Call the updateRunNodes activity
			result, err := activities.updateRunNodes(ctx, updateRunNodesArgs{
				RunID:         tt.runID,
				NodeHostnames: tt.nodeHostnames,
			})

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error but got none")
				}
				if tt.errorContains != "" && !strings.Contains(err.Error(), tt.errorContains) {
					t.Errorf("expected error to contain %q, got: %v", tt.errorContains, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("expected no error but got: %v", err)
			}

			if result == nil {
				t.Fatal("expected non-nil result")
			}

			// Verify the hostnames were actually inserted into screentest_runs_nodes
			query := `SELECT hostname FROM screentest_runs_nodes WHERE run_id = $1 ORDER BY hostname`
			rows, err := db.Query(ctx, query, tt.runID)
			if err != nil {
				t.Fatalf("failed to query hostnames: %v", err)
			}

			insertedHostnames, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				t.Fatalf("failed to collect hostnames: %v", err)
			}

			if len(insertedHostnames) != len(tt.nodeHostnames) {
				t.Fatalf("expected %d hostnames but got %d", len(tt.nodeHostnames), len(insertedHostnames))
			}

			// Sort both slices for comparison
			expectedSorted := make([]string, len(tt.nodeHostnames))
			copy(expectedSorted, tt.nodeHostnames)
			sort.Strings(expectedSorted)

			// Verify each hostname was inserted correctly
			for i, hostname := range expectedSorted {
				if insertedHostnames[i] != hostname {
					t.Errorf("expected hostname %s at position %d but got %s", hostname, i, insertedHostnames[i])
				}
			}
		})
	}
}

func TestCreateRunRecord_CapturesRequestedBy(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	mainStore, _, err := pgxstore.NewPGXStore(ctx, db.Config().ConnString(), nil, logger)
	if err != nil {
		t.Fatalf("NewPGXStore: %v", err)
	}
	activities := &screentestActivities{
		module: &Module{
			pool:      db,
			mainStore: mainStore,
			logger:    logger,
		},
	}

	// Test with a user email set (as would come from auth claims)
	args := createRunRecordArgs{
		WorkflowID: "test-workflow-123",
		RunID:      "test-run-123",
		Options: ScreenTestOptions{
			ScriptName:     "test.star",
			EntrypointName: "test_workflow",
			NodeSelection: &NodeSelectionConfig{
				ExplicitNodes: []string{"test-node"},
			},
			MaxParallelTests: 1,
			RequestedBy:      "test-user@fixture.example.com", // Simulates auth.ClaimsFromContext().Email
		},
	}

	_, err = activities.createRunRecord(ctx, args)
	if err != nil {
		t.Fatalf("createRunRecord failed: %v", err)
	}

	// Verify the run was created with the correct requested_by value
	run, err := GetScreenTestRun(ctx, db, args.RunID)
	if err != nil {
		t.Fatalf("GetScreenTestRun failed: %v", err)
	}

	if run.RequestedBy != "test-user@fixture.example.com" {
		t.Errorf("expected requested_by to be 'test-user@fixture.example.com', got %q", run.RequestedBy)
	}

	// Also test with empty RequestedBy (unauthenticated request)
	argsNoAuth := createRunRecordArgs{
		WorkflowID: "test-workflow-456",
		RunID:      "test-run-456",
		Options: ScreenTestOptions{
			ScriptName:     "test.star",
			EntrypointName: "test_workflow",
			NodeSelection: &NodeSelectionConfig{
				ExplicitNodes: []string{"test-node"},
			},
			MaxParallelTests: 1,
			RequestedBy:      "", // Make sure we support empty string. No auth will set the user as unknown-user
		},
	}

	_, err = activities.createRunRecord(ctx, argsNoAuth)
	if err != nil {
		t.Fatalf("createRunRecord (no auth) failed: %v", err)
	}

	runNoAuth, err := GetScreenTestRun(ctx, db, argsNoAuth.RunID)
	if err != nil {
		t.Fatalf("GetScreenTestRun (no auth) failed: %v", err)
	}

	if runNoAuth.RequestedBy != "" {
		t.Errorf("expected requested_by to be empty, got %q", runNoAuth.RequestedBy)
	}
}

func TestCreateRunRecord_RequestedByIsMaestroSchedulerWhenActorIdentityIsWorkflowMaestroScheduler(t *testing.T) {
	t.Parallel()

	var ctx context.Context
	var want string
	var got string
	var screenTestRun *ScreenTestRun
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	logger := slogt.New(t)
	mainStore, _, err := pgxstore.NewPGXStore(context.Background(), db.Config().ConnString(), nil, logger)
	if err != nil {
		t.Fatalf("NewPGXStore: %v", err)
	}
	activities := &screentestActivities{
		module: &Module{
			pool:      db,
			mainStore: mainStore,
			logger:    logger,
		},
	}
	ctx = identity.WithIdentity(context.Background(), identity.ForWorkflow("maestro-scheduler"))
	want = "maestro-scheduler"
	_, err = activities.createRunRecord(ctx, createRunRecordArgs{
		WorkflowID: "e2e_touchless_screen_test_pipeline",
		RunID:      "e2e_touchless_screen_test_pipeline-run",
		Options: ScreenTestOptions{
			ScriptName:     "e2e_touchless_pipeline.star",
			EntrypointName: "pipeline_main_live",
			NodeSelection: &NodeSelectionConfig{
				ExplicitNodes: []string{"test-node"},
			},
			MaxParallelTests: 1,
			RequestedBy:      "",
		},
	})
	if err != nil {
		t.Fatalf("createRunRecord() error = %v", err)
	}
	screenTestRun, err = GetScreenTestRun(ctx, db, "e2e_touchless_screen_test_pipeline-run")
	if err != nil {
		t.Fatalf("GetScreenTestRun() error = %v", err)
	}
	got = screenTestRun.RequestedBy
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestCreateRunRecord_RequestedByKeepsNonEmptyOptionsWhenActorIdentityIsValid(t *testing.T) {
	t.Parallel()

	var ctx context.Context
	var want string
	var got string
	var screenTestRun *ScreenTestRun
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	logger := slogt.New(t)
	mainStore, _, err := pgxstore.NewPGXStore(context.Background(), db.Config().ConnString(), nil, logger)
	if err != nil {
		t.Fatalf("NewPGXStore: %v", err)
	}
	activities := &screentestActivities{
		module: &Module{
			pool:      db,
			mainStore: mainStore,
			logger:    logger,
		},
	}
	ctx = identity.WithIdentity(context.Background(), identity.ForWorkflow("maestro-scheduler"))
	want = "requester@example.com"
	_, err = activities.createRunRecord(ctx, createRunRecordArgs{
		WorkflowID: "e2e_touchless_screen_test_pipeline",
		RunID:      "e2e_touchless_screen_test_pipeline-options-run",
		Options: ScreenTestOptions{
			ScriptName:     "e2e_touchless_pipeline.star",
			EntrypointName: "pipeline_main_live",
			NodeSelection: &NodeSelectionConfig{
				ExplicitNodes: []string{"test-node"},
			},
			MaxParallelTests: 1,
			RequestedBy:      want,
		},
	})
	if err != nil {
		t.Fatalf("createRunRecord() error = %v", err)
	}
	screenTestRun, err = GetScreenTestRun(ctx, db, "e2e_touchless_screen_test_pipeline-options-run")
	if err != nil {
		t.Fatalf("GetScreenTestRun() error = %v", err)
	}
	got = screenTestRun.RequestedBy
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestCreateRunRecord_RequestedByRemainsEmptyWhenActorIdentityIsInvalidAndOptionsAreEmpty(t *testing.T) {
	t.Parallel()
	var ctx context.Context
	var want string
	var got string
	var screenTestRun *ScreenTestRun
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	logger := slogt.New(t)
	mainStore, _, err := pgxstore.NewPGXStore(context.Background(), db.Config().ConnString(), nil, logger)
	if err != nil {
		t.Fatalf("NewPGXStore: %v", err)
	}
	activities := &screentestActivities{
		module: &Module{
			pool:      db,
			mainStore: mainStore,
			logger:    logger,
		},
	}
	ctx = identity.WithIdentity(context.Background(), identity.Identity{Type: identity.Type("service"), ActorID: "svc"})
	want = ""
	_, err = activities.createRunRecord(ctx, createRunRecordArgs{
		WorkflowID: "e2e_touchless_screen_test_pipeline",
		RunID:      "e2e_touchless_screen_test_pipeline-invalid-run",
		Options: ScreenTestOptions{
			ScriptName:     "e2e_touchless_pipeline.star",
			EntrypointName: "pipeline_main_live",
			NodeSelection: &NodeSelectionConfig{
				ExplicitNodes: []string{"test-node"},
			},
			MaxParallelTests: 1,
			RequestedBy:      want,
		},
	})
	if err != nil {
		t.Fatalf("createRunRecord() error = %v", err)
	}
	screenTestRun, err = GetScreenTestRun(ctx, db, "e2e_touchless_screen_test_pipeline-invalid-run")
	if err != nil {
		t.Fatalf("GetScreenTestRun() error = %v", err)
	}
	got = screenTestRun.RequestedBy
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestGetScreenTestProcessStatus(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	logger := slogt.New(t)

	nr := newMockNodeRegistryProvider()
	nr.AddNode("cluster-1", "host-001", "dcn-001")
	nr.AddNode("cluster-1", "host-002", "dcn-002")
	nr.AddNode("cluster-1", "host-003", "dcn-003")

	store := results.NewStore(pool, nil)
	module := &Module{
		pool:                 pool,
		logger:               logger,
		nodeRegistryProvider: nr,
		resultsStore:         store,
	}
	ha := &screentestActivities{module: module}

	// Seed the screentest_node_health snapshot table directly
	_, err := pool.Exec(ctx, `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at)
		VALUES ($1, 'dcn-001', true, now()), ($1, 'dcn-002', false, now())
		ON CONFLICT (tenant_uuid, datacenter_node_id) DO UPDATE SET is_node_healthy = EXCLUDED.is_node_healthy, occurred_at = EXCLUDED.occurred_at`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("failed to seed screentest_node_health: %v", err)
	}

	t.Run("CorrectStatuses", func(t *testing.T) {
		result, err := ha.GetScreenTestProcessStatus(ctx, GetScreenTestProcessStatusArgs{
			Hostnames: []string{"host-001", "host-002", "host-003"},
		})
		if err != nil {
			t.Fatalf("GetScreenTestProcessStatus() failed: %v", err)
		}
		if len(result.Results) != 3 {
			t.Fatalf("expected 3 results, got %d", len(result.Results))
		}

		statusMap := make(map[string]string)
		for _, entry := range result.Results {
			statusMap[entry.Hostname] = entry.Status
		}

		if statusMap["host-001"] != results.ProcessStatusPassed {
			t.Errorf("expected host-001 status %q, got %q", results.ProcessStatusPassed, statusMap["host-001"])
		}
		if statusMap["host-002"] != results.ProcessStatusFailed {
			t.Errorf("expected host-002 status %q, got %q", results.ProcessStatusFailed, statusMap["host-002"])
		}
		if statusMap["host-003"] != results.ProcessStatusNotFound {
			t.Errorf("expected host-003 status %q, got %q", results.ProcessStatusNotFound, statusMap["host-003"])
		}
	})

	t.Run("EmptyHostnames", func(t *testing.T) {
		result, err := ha.GetScreenTestProcessStatus(ctx, GetScreenTestProcessStatusArgs{
			Hostnames: []string{},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result.Results) != 0 {
			t.Errorf("expected empty results, got %d", len(result.Results))
		}
	})

	t.Run("NodeNotFoundReturnsNotFoundStatus", func(t *testing.T) {
		result, err := ha.GetScreenTestProcessStatus(ctx, GetScreenTestProcessStatusArgs{
			Hostnames: []string{"nonexistent-host"},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result.Results) != 1 {
			t.Fatalf("expected 1 result, got %d", len(result.Results))
		}
		entry := result.Results[0]
		if entry.Hostname != "nonexistent-host" {
			t.Errorf("expected hostname 'nonexistent-host', got %q", entry.Hostname)
		}
		if entry.Status != results.ProcessStatusNotFound {
			t.Errorf("expected status %q, got %q", results.ProcessStatusNotFound, entry.Status)
		}
		if entry.DatacenterNodeID != "" {
			t.Errorf("expected empty datacenter_node_id, got %q", entry.DatacenterNodeID)
		}
	})
}

func TestMarkNodeState(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	logger := slogt.New(t)

	mockNR := newMockNodeRegistryProvider().
		AddNode("test-cluster", "node-001", "node-001")
	store := results.NewStore(pool, nil)
	module := &Module{
		nodeRegistryProvider: mockNR,
		logger:               logger,
		pool:                 pool,
		resultsStore:         store,
	}
	activities := &screentestActivities{module: module}

	t.Run("Success", func(t *testing.T) {
		reason := "NCCL bandwidth below threshold"
		result, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "test-cluster",
			Hostnames: []string{"node-001"},
			Health:    results.NodeHealthFailed,
			Reason:    &reason,
		})
		if err != nil {
			t.Fatalf("MarkNodeState() failed: %v", err)
		}
		if len(result.Results) != 1 {
			t.Fatalf("Expected 1 result, got %d", len(result.Results))
		}
		entry := result.Results[0]
		if entry.HistoryID == 0 {
			t.Error("Expected non-zero HistoryID")
		}
		if entry.DatacenterNodeID != "node-001" {
			t.Errorf("DatacenterNodeID = %q, want %q", entry.DatacenterNodeID, "node-001")
		}

		// Verify reason is persisted in DB
		var storedReason *string
		err = pool.QueryRow(ctx, `
			SELECT reason FROM screentest_node_health_history WHERE id = $1`,
			entry.HistoryID,
		).Scan(&storedReason)
		if err != nil {
			t.Fatalf("Failed to read persisted record: %v", err)
		}
		if storedReason == nil || *storedReason != reason {
			t.Errorf("Reason persisted = %v, want %q", storedReason, reason)
		}
	})

	t.Run("NodeNotFound", func(t *testing.T) {
		result, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "nonexistent-cluster",
			Hostnames: []string{"nonexistent-host"},
			Health:    results.NodeHealthPassed,
		})
		if err != nil {
			t.Fatalf("MarkNodeState() failed: %v", err)
		}
		if len(result.Results) != 0 {
			t.Errorf("Expected 0 results, got %d", len(result.Results))
		}
	})

	t.Run("EmptyClusterID", func(t *testing.T) {
		result, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "",
			Hostnames: []string{"node-001"},
			Health:    results.NodeHealthPassed,
		})
		if err != nil {
			t.Fatalf("MarkNodeState() failed: %v", err)
		}
		if len(result.Results) != 1 {
			t.Fatalf("Expected 1 result, got %d", len(result.Results))
		}
		if result.Results[0].DatacenterNodeID != "node-001" {
			t.Errorf("DatacenterNodeID = %q, want %q", result.Results[0].DatacenterNodeID, "node-001")
		}
	})

	t.Run("EmptyClusterIDAmbiguousHostname", func(t *testing.T) {
		mockNR.AddNode("other-cluster", "node-001", "node-001-other-cluster")
		_, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "",
			Hostnames: []string{"node-001"},
			Health:    results.NodeHealthPassed,
		})
		if err == nil {
			t.Fatal("Expected error for ambiguous hostname")
		}
		if !strings.Contains(err.Error(), "matched multiple current node registry entries") {
			t.Errorf("Expected ambiguous hostname error, got: %v", err)
		}
	})

	t.Run("EmptyHostnames", func(t *testing.T) {
		result, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "test-cluster",
			Hostnames: nil,
			Health:    results.NodeHealthPassed,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result.Results) != 0 {
			t.Errorf("expected empty results, got %d", len(result.Results))
		}
	})

	t.Run("StaleNodeSkipped", func(t *testing.T) {
		result, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "test-cluster",
			Hostnames: []string{"node-001", "node-stale"},
			Health:    results.NodeHealthFailed,
		})
		if err != nil {
			t.Fatalf("MarkNodeState() failed: %v", err)
		}
		if len(result.Results) != 1 {
			t.Fatalf("Expected 1 result, got %d", len(result.Results))
		}
		if result.Results[0].DatacenterNodeID != "node-001" {
			t.Errorf("DatacenterNodeID = %q, want %q", result.Results[0].DatacenterNodeID, "node-001")
		}
	})

	t.Run("DuplicateHostnames", func(t *testing.T) {
		_, err := activities.MarkNodeState(ctx, MarkNodeStateArgs{
			ClusterID: "test-cluster",
			Hostnames: []string{"node-001", "node-001"},
			Health:    results.NodeHealthPassed,
		})
		if err == nil {
			t.Fatal("Expected error for duplicate hostnames")
		}
		if !strings.Contains(err.Error(), "duplicate hostname") {
			t.Errorf("Expected error about duplicate hostname, got: %v", err)
		}
	})
}

// TestMarkNodeProcessed verifies that MarkNodeProcessed updates screentest_node_health rows
// that have processed_at NULL by setting processed_at to the current timestamp, and leaves
// rows in place (no purge). Both seeded rows have processed_at NULL so both are updated.
func TestMarkNodeProcessed(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	store := results.NewStore(db, nil)
	module := &Module{pool: db, logger: logger, nodeRegistryProvider: newMockNodeRegistryProvider(), resultsStore: store}
	activities := &screentestActivities{module: module}

	// Seed screentest_node_health with processed_at NULL and fixed occurred_at for validation.
	occurredAt := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	_, err := db.Exec(ctx, `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at, fetched_at, processed_source)
		VALUES
			($1, 'dn-001', false, $2, now(), 'api'),
			($1, 'dn-002', false, $2, now(), 'api')
	`, tenant.DefaultTenantUUID, occurredAt)
	if err != nil {
		t.Fatalf("failed to seed screentest_node_health: %v", err)
	}

	_, err = activities.MarkNodeProcessed(ctx, MarkNodeProcessedArgs{
		Entries: []MarkNodeProcessedEntry{
			{DatacenterNodeID: "dn-001", Hostname: "node-a", OccurredAt: occurredAt},
			{DatacenterNodeID: "dn-002", Hostname: "node-b", OccurredAt: occurredAt},
		},
	})
	if err != nil {
		t.Fatalf("MarkNodeProcessed failed: %v", err)
	}

	// Rows must still exist and have processed_at set.
	var count int
	err = db.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_node_health WHERE datacenter_node_id IN ('dn-001','dn-002') AND processed_at IS NOT NULL").Scan(&count)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 rows with processed_at set, got %d", count)
	}
}

// TestMarkNodeProcessed_AcceptsGetScreenTestProcessStatusResult verifies that mark_node_processed
// correctly handles input that matches the return type of get_screen_test_process_status: a list of
// GetScreenTestProcessStatusEntry with datacenter_node_id and occurred_at (both required for validation).
func TestMarkNodeProcessed_AcceptsGetScreenTestProcessStatusResult(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	store := results.NewStore(db, nil)
	module := &Module{pool: db, logger: logger, nodeRegistryProvider: newMockNodeRegistryProvider(), resultsStore: store}
	activities := &screentestActivities{module: module}

	occurredAt := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	// Seed screentest_node_health with processed_at NULL and fixed occurred_at.
	_, err := db.Exec(ctx, `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at, fetched_at, processed_source)
		VALUES
			($1, 'dn-001', false, $2, now(), 'api'),
			($1, 'dn-002', false, $2, now(), 'api')
	`, tenant.DefaultTenantUUID, occurredAt)
	if err != nil {
		t.Fatalf("failed to seed screentest_node_health: %v", err)
	}

	// Simulate the list returned by get_screen_test_process_status; entries must include occurred_at for validation.
	statuses := []*GetScreenTestProcessStatusEntry{
		{DatacenterNodeID: "dn-001", Hostname: "node-a", Status: "passed", OccurredAt: &occurredAt},
		nil,
		{DatacenterNodeID: "dn-002", Hostname: "node-b", Status: "failed", OccurredAt: &occurredAt},
		{DatacenterNodeID: "", Hostname: "skip-me", Status: "not_found"},
	}

	// Build Entries the same way the Starlark mark_node_processed callback does (with occurred_at required).
	entries := make([]MarkNodeProcessedEntry, 0)
	for _, e := range statuses {
		if e == nil || e.DatacenterNodeID == "" || e.OccurredAt == nil {
			continue
		}
		entries = append(entries, MarkNodeProcessedEntry{DatacenterNodeID: e.DatacenterNodeID, Hostname: e.Hostname, OccurredAt: *e.OccurredAt})
	}

	_, err = activities.MarkNodeProcessed(ctx, MarkNodeProcessedArgs{
		Entries: entries,
	})
	if err != nil {
		t.Fatalf("MarkNodeProcessed failed: %v", err)
	}

	var count int
	err = db.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_node_health WHERE datacenter_node_id IN ('dn-001','dn-002') AND processed_at IS NOT NULL").Scan(&count)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if count != 2 {
		t.Errorf("expected 2 rows with processed_at set, got %d", count)
	}
}

// TestMarkNodeProcessed_Validation ensures empty datacenter_node_ids returns success with no work done.
func TestMarkNodeProcessed_Validation(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	module := &Module{pool: db, logger: logger, nodeRegistryProvider: newMockNodeRegistryProvider()}
	activities := &screentestActivities{module: module}

	t.Run("empty entries returns success", func(t *testing.T) {
		_, err := activities.MarkNodeProcessed(ctx, MarkNodeProcessedArgs{
			Entries: []MarkNodeProcessedEntry{},
		})
		if err != nil {
			t.Errorf("expected no error for empty datacenter_node_ids, got: %v", err)
		}
	})
}

// TestMarkNodeProcessed_UnknownIDs ensures that when the given entries reference datacenter_node_ids
// that do not exist in screentest_node_health, MarkNodeProcessed returns a validation error and
// does not update any rows.
func TestMarkNodeProcessed_UnknownIDs(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	store := results.NewStore(db, nil)
	module := &Module{pool: db, logger: logger, nodeRegistryProvider: newMockNodeRegistryProvider(), resultsStore: store}
	activities := &screentestActivities{module: module}

	// Seed one row so we can verify validation fails for unknown IDs before any update.
	_, err := db.Exec(ctx, `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at, fetched_at, processed_source)
		VALUES ($1, 'dn-001', false, now(), now(), 'api')
	`, tenant.DefaultTenantUUID)
	if err != nil {
		t.Fatalf("failed to seed screentest_node_health: %v", err)
	}

	occurredAt := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	_, err = activities.MarkNodeProcessed(ctx, MarkNodeProcessedArgs{
		Entries: []MarkNodeProcessedEntry{
			{DatacenterNodeID: "unknown-1", Hostname: "unknown-1", OccurredAt: occurredAt},
			{DatacenterNodeID: "unknown-2", Hostname: "unknown-2", OccurredAt: occurredAt},
		},
	})
	if err == nil {
		t.Fatal("expected validation error for unknown datacenter_node_ids, got nil")
	}
	if !strings.Contains(err.Error(), "not found") && !strings.Contains(err.Error(), "unknown-1") {
		t.Errorf("expected error to mention not found or unknown-1, got: %v", err)
	}

	// No rows should have been updated.
	var countProcessed int
	err = db.QueryRow(ctx, "SELECT COUNT(*) FROM screentest_node_health WHERE processed_at IS NOT NULL").Scan(&countProcessed)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if countProcessed != 0 {
		t.Errorf("expected 0 rows with processed_at set, got %d", countProcessed)
	}
}

// TestMarkNodeProcessed_NoOverrideWhenAlreadyProcessed verifies that rows which already have
// processed_at set are not modified: we seed one row with processed_at NULL (dn-001) and one with
// processed_at set to a past time (dn-002). After calling MarkNodeProcessed for both IDs,
// only dn-001 should have processed_at set; dn-002's processed_at must remain unchanged.
func TestMarkNodeProcessed_NoOverrideWhenAlreadyProcessed(t *testing.T) {
	t.Parallel()

	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	ctx := context.Background()
	logger := slogt.New(t)

	store := results.NewStore(db, nil)
	module := &Module{pool: db, logger: logger, nodeRegistryProvider: newMockNodeRegistryProvider(), resultsStore: store}
	activities := &screentestActivities{module: module}

	occurredAt := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	// dn-001: processed_at NULL (will be updated). dn-002: processed_at already set (must not be overridden).
	_, err := db.Exec(ctx, `
		INSERT INTO screentest_node_health (tenant_uuid, datacenter_node_id, is_node_healthy, occurred_at, fetched_at, processed_at, processed_source)
		VALUES
			($1, 'dn-001', false, $2, now(), NULL, 'api'),
			($1, 'dn-002', false, $2, now(), now() - interval '1 hour', 'api')
	`, tenant.DefaultTenantUUID, occurredAt)
	if err != nil {
		t.Fatalf("failed to seed screentest_node_health: %v", err)
	}

	var processedAtBefore *time.Time
	err = db.QueryRow(ctx, "SELECT processed_at FROM screentest_node_health WHERE datacenter_node_id = 'dn-002'").Scan(&processedAtBefore)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	_, err = activities.MarkNodeProcessed(ctx, MarkNodeProcessedArgs{
		Entries: []MarkNodeProcessedEntry{
			{DatacenterNodeID: "dn-001", Hostname: "node-a", OccurredAt: occurredAt},
			{DatacenterNodeID: "dn-002", Hostname: "node-b", OccurredAt: occurredAt},
		},
	})
	if err != nil {
		t.Fatalf("MarkNodeProcessed failed: %v", err)
	}

	// dn-002's processed_at must be unchanged.
	var processedAtAfter *time.Time
	err = db.QueryRow(ctx, "SELECT processed_at FROM screentest_node_health WHERE datacenter_node_id = 'dn-002'").Scan(&processedAtAfter)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if processedAtBefore == nil || processedAtAfter == nil {
		t.Fatal("processed_at should be non-nil for dn-002")
	}
	if !processedAtBefore.Equal(*processedAtAfter) {
		t.Errorf("dn-002 processed_at was overridden: before %v, after %v", *processedAtBefore, *processedAtAfter)
	}
}

// a rack name narrows the domain's hostnames to that rack's, by each node's
// own location; a rack with no nodes in the domain is refused
func TestGetHostnamesInDomainRackNarrowing(t *testing.T) {
	ctx := context.Background()
	provider := &mockTopologyProvider{
		topology: &topology.Topology{Blocks: []*topology.Block{
			topology.NewBlock(1, "block1", "", []string{"d1-r1-n1", "d1-r1-n2", "d1-r2-n1"}),
		}},
		domainNameByHost: map[string]string{"d1-r1-n1": "d1", "d1-r1-n2": "d1", "d1-r2-n1": "d1"},
		rackNameByHost:   map[string]string{"d1-r1-n1": "r1", "d1-r1-n2": "r1", "d1-r2-n1": "r2"},
	}
	ha := &screentestActivities{module: &Module{topologyProvider: provider, logger: slogt.New(t)}}

	got, err := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{Hostname: "d1-r1-n1", RackName: "r1"})
	if err != nil || !reflect.DeepEqual(got.Hostnames, []string{"d1-r1-n1", "d1-r1-n2"}) {
		t.Errorf("rack r1 = %v, %v, want its two nodes", got, err)
	}
	if !reflect.DeepEqual(got.RackNames, []string{"r1"}) {
		t.Errorf("rack r1 racks = %v, want only r1", got.RackNames)
	}
	if _, err := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{Hostname: "d1-r1-n1", RackName: "r9"}); err == nil || !strings.Contains(err.Error(), "no nodes in the domain") {
		t.Errorf("err = %v, want a rack outside the domain refused", err)
	}
	// a domain-wide read names every rack its nodes sit in, for the reset to
	// close their overrides
	whole, wholeErr := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{Hostname: "d1-r1-n1", RequireDomainName: true, ResolveRacks: true})
	if wholeErr != nil || !reflect.DeepEqual(whole.RackNames, []string{"r1", "r2"}) || whole.DomainName != "d1" {
		t.Errorf("domain read = %+v, %v, want racks r1 and r2 under d1", whole, wholeErr)
	}
	// the domain name alone resolves no racks
	if plain, plainErr := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{Hostname: "d1-r1-n1", RequireDomainName: true}); plainErr != nil || plain.RackNames != nil {
		t.Errorf("domain-name read = %+v, %v, want no racks resolved", plain, plainErr)
	}
}

// a cluster with no rack naming has no racks to scope a reset to: a rack-scoped
// read is refused for good, and a domain-wide one simply names none
func TestGetHostnamesInDomainWithoutRackNaming(t *testing.T) {
	ctx := context.Background()
	provider := &mockTopologyProvider{
		topology: &topology.Topology{Blocks: []*topology.Block{
			topology.NewBlock(1, "block1", "", []string{"n1", "n2"}),
		}},
		domainNameNotConfigured: true,
	}
	ha := &screentestActivities{module: &Module{topologyProvider: provider, logger: slogt.New(t)}}

	_, err := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{Hostname: "n1", RackName: "r1"})
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != "InvalidArgument" {
		t.Errorf("err = %v, want a non-retryable InvalidArgument for a rack on a cluster without rack naming", err)
	}
	got, err := ha.getHostnamesInDomain(ctx, getHostnamesInDomainArgs{Hostname: "n1", ResolveRacks: true})
	if err != nil || !reflect.DeepEqual(got.Hostnames, []string{"n1", "n2"}) || len(got.RackNames) != 0 {
		t.Errorf("domain-wide read = %+v, %v, want the hostnames and no racks", got, err)
	}
}
