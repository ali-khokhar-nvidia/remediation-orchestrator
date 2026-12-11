// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	temporalclient "go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	internalworker "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const historiesEnvVar = "SCREENTEST_REPLAY_HISTORIES_DIR"

// replayStubWorker satisfies sdk/worker.Worker for replay-only module construction.
// Activities are never executed during replay; only the closure that calls
// workflow.ExecuteActivity is needed.
type replayStubWorker struct{}

func (replayStubWorker) RegisterWorkflow(string, any) {}
func (replayStubWorker) RegisterActivity(string, any) {}
func (replayStubWorker) RegisterDynamicActivity(any)  {}
func (replayStubWorker) RegisterDynamicWorkflow(any)  {}
func (replayStubWorker) Run(<-chan any) error         { return nil }
func (replayStubWorker) Start() (func(), error)       { return func() {}, nil }
func (replayStubWorker) Stop()                        {}
func (replayStubWorker) TaskQueue() string            { return "replay-stub" }

var _ internalworker.Worker = replayStubWorker{}

var ReplayTestRuntimeBuilder func(*testing.T) *scriptrt.Runtime

func newReplayModule(t *testing.T) *Module {
	t.Helper()
	stubW := replayStubWorker{}
	ft := temporalutil.DefaultFastTimeout
	var runtime *scriptrt.Runtime
	if os.Getenv(historiesEnvVar) != "" {
		if ReplayTestRuntimeBuilder == nil {
			t.Fatal("native history replay requires the private runtime test registration")
		}
		runtime = ReplayTestRuntimeBuilder(t)
	}
	stubMaestro := core.New(nil, runtime, stubW, nil, workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	return &Module{
		tenantWorkflowExecutor: stubMaestro.TenantWorkflowExecutor,
		config:                 &ModuleConfig{MaxParallelTests: 1, MaxParallelTestsCap: 5000},
		logger:                 slogt.New(t),
		Worker:                 stubW,
		wfOps: WorkflowOps{
			GetLatestScriptFn:          stubMaestro.GetLatestScript,
			ExecuteChildWorkflowFn:     stubMaestro.ExecuteChildWorkflow,
			QueryWorkflowResultFn:      stubMaestro.QueryWorkflowResult,
			HasEntrypointFn:            stubMaestro.HasEntrypoint,
			GetEntrypointsFn:           stubMaestro.GetEntrypoints,
			GetEntrypointFn:            stubMaestro.GetEntrypoint,
			GetEntrypointsByScriptIDFn: stubMaestro.GetEntrypointsByScriptID,
		},

		fetchCandidateNodesFn:        temporalutil.NewExecuteActivityFunc[fetchCandidateNodesArgs, fetchCandidateNodesResult]("screentest", "fetch_candidate_nodes", nil, ft),
		getTopologyFn:                temporalutil.NewExecuteActivityFunc[getTopologyArgs, getTopologyResult]("screentest", "get_topology", nil, ft),
		getScreenTestProcessStatusFn: temporalutil.NewExecuteActivityFunc[GetScreenTestProcessStatusArgs, GetScreenTestProcessStatusResult]("screentest", "get_screen_test_process_status", nil, ft),
		executeScreenTestWorkflowFn:  temporalutil.NewExecuteActivityFunc[executeScreenTestWorkflowArgs, executeScreenTestWorkflowResult]("screentest", "execute_screen_test_workflow", nil, ft),
		createRunRecordFn:            temporalutil.NewExecuteActivityFunc[createRunRecordArgs, createRunRecordResult]("screentest", "insert_run_in_db", nil, ft),
		checkpointScreentestRunFn:    temporalutil.NewExecuteActivityFunc[checkpointScreentestRunArgs, checkpointScreentestRunResult]("screentest", "checkpoint_screentest_run", nil, ft),
		sendCompletionNotificationV2Fn: temporalutil.NewExecuteActivityFunc[checkpointScreentestRunArgs, sendCompletionNotificationV2Result](
			"screentest", "send_completion_notification_v2", nil, ft),
		insertPhaseTemporalRunFn:         temporalutil.NewExecuteActivityFunc[insertPhaseTemporalRunArgs, insertPhaseTemporalRunResult]("screentest", "insert_phase_temporal_run", nil, ft),
		checkpointNodeGroupBatchInsertFn: temporalutil.NewExecuteActivityFunc[checkpointNodeGroupBatchInsertArgs, checkpointNodeGroupBatchInsertResult]("screentest", "checkpoint_node_group_batch_insert", nil, ft),
		checkpointNodeGroupRunUpdateFn:   temporalutil.NewExecuteActivityFunc[checkpointNodeGroupRunUpdateArgs, checkpointNodeGroupRunUpdateResult]("screentest", "checkpoint_node_group_run_update", nil, ft),
		dispatchRunAnalysisFn:            temporalutil.NewExecuteActivityFunc[dispatchRunAnalysisArgs, dispatchRunAnalysisResult]("screentest", "dispatch_run_analysis", nil, ft),
		checkpointPhaseRunInsertFn:       temporalutil.NewExecuteActivityFunc[checkpointPhaseRunStartArgs, checkpointPhaseRunStartResult]("screentest", "checkpoint_phase_run_start", nil, ft),
		checkpointPhaseRunUpdateFn:       temporalutil.NewExecuteActivityFunc[checkpointPhaseRunUpdateArgs, checkpointPhaseRunUpdateResult]("screentest", "checkpoint_phase_run_update", nil, ft),
		updateRunNodesFn:                 temporalutil.NewExecuteActivityFunc[updateRunNodesArgs, updateRunNodesResult]("screentest", "update_run_nodes", nil, ft),
		executeScreenTestCanLaunchFn:     temporalutil.NewExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult]("screentest", "execute_screen_test_can_launch_fn", nil, ft),
		updateScreenTestRunScriptIDFn:    temporalutil.NewExecuteActivityFunc[UpdateScreenTestRunScriptIDArgs, UpdateScreenTestRunScriptIDResult]("screentest", "update_screen_test_run_script_id", nil, ft),
		getScreentestRunSummaryFn:        temporalutil.NewExecuteActivityFunc[GetScreentestRunSummaryArgs, GetScreentestRunSummaryResult]("screentest", "get_screentest_run_summary", nil, ft),

		recordEventFn:                 temporalutil.NewExecuteActivityFunc[history.RecordEventArgs, history.RecordEventResult]("screentest", "record_event", nil, ft),
		recordEventForWorkflowFn:      temporalutil.NewExecuteActivityFunc[history.RecordEventForWorkflowArgs, history.RecordEventForWorkflowResult]("screentest", "record_event_for_workflow", nil, ft),
		batchRecordEventFn:            temporalutil.NewExecuteActivityFunc[history.BatchRecordEventArgs, history.RecordEventResult]("screentest", "batch_record_event", nil, ft),
		batchRecordEventForWorkflowFn: temporalutil.NewExecuteActivityFunc[history.BatchRecordEventForWorkflowArgs, history.RecordEventResult]("screentest", "batch_record_event_for_workflow", nil, ft),
		getLatestEventsFn:             temporalutil.NewExecuteActivityFunc[history.GetLatestEventsArgs, history.GetLatestEventsResult]("screentest", "get_latest_event", nil, ft),
		insertOrchestrationTemporalRunFn: temporalutil.NewExecuteActivityFunc[insertOrchestrationTemporalRunArgs, insertOrchestrationTemporalRunResult](
			"screentest", "insert_orchestration_temporal_run", nil, ft),

		acquireNodeLocksFn:    temporalutil.NewExecuteActivityFunc[AcquireNodeLocksArgs, AcquireNodeLocksResult]("screentest", "acquire_node_locks", nil, ft),
		releaseNodeLocksFn:    temporalutil.NewExecuteActivityFunc[ReleaseNodeLocksArgs, ReleaseNodeLocksResult]("screentest", "release_node_locks", nil, ft),
		cleanupOldNodeLocksFn: temporalutil.NewExecuteActivityFunc[CleanupOldNodeLocksArgs, CleanupOldNodeLocksResult]("screentest", "cleanup_old_node_locks", nil, ft),
		markNodeProcessedFn:   temporalutil.NewExecuteActivityFunc[MarkNodeProcessedArgs, MarkNodeProcessedResult]("screentest", "mark_node_processed", nil, ft),
		listLockedNodesFn:     temporalutil.NewExecuteActivityFunc[ListLockedNodesArgs, ListLockedNodesResult]("screentest", "list_locked_nodes", nil, ft),
		markNodeStateFn:       temporalutil.NewExecuteActivityFunc[MarkNodeStateArgs, MarkNodeStateResult]("screentest", "mark_node_state", nil, ft),

		getMaxNodeHealthHistoryIDFn:    temporalutil.NewExecuteActivityFunc[getMaxNodeHealthHistoryIDArgs, getMaxNodeHealthHistoryIDResult]("screentest", "get_max_node_health_history_id", nil, ft),
		fetchRemoteNodeHealthHistoryFn: temporalutil.NewExecuteActivityFunc[fetchRemoteNodeHealthHistoryArgs, fetchRemoteNodeHealthHistoryResult]("screentest", "fetch_remote_node_health_history", nil, ft),
		upsertNodeHealthFn:             temporalutil.NewExecuteActivityFunc[upsertNodeHealthArgs, upsertNodeHealthResult]("screentest", "upsert_node_health", nil, ft),

		// Agent classification fan-out + per-failure runner activity funcs, so
		// the replayer can replay both workflows' histories once a dispatcher
		// produces them.
		acquireAgentLockFn:                temporalutil.NewExecuteActivityFunc[acquireAgentLockArgs, acquireAgentLockResult]("screentest", "acquire_agent_lock", nil, ft),
		getFailureDetailsFn:               temporalutil.NewExecuteActivityFunc[getFailureDetailsArgs, getFailureDetailsResult]("screentest", "get_failure_details", nil, ft),
		writeAgentClassificationFn:        temporalutil.NewExecuteActivityFunc[WriteAgentClassificationArgs, writeAgentClassificationResult]("screentest", "write_agent_classification", nil, ft),
		writeAgentClassificationMetricsFn: temporalutil.NewExecuteActivityFunc[WriteAgentClassificationMetricsArgs, writeAgentClassificationMetricsResult]("screentest", "write_agent_classification_metrics", nil, ft),
		writeShadowClassificationFn:       temporalutil.NewExecuteActivityFunc[writeShadowClassificationArgs, writeShadowClassificationResult]("screentest", "write_shadow_classification", nil, ft),
		getFailuresByStateFn:              temporalutil.NewExecuteActivityFunc[getFailuresByStateArgs, getFailuresByStateResult]("screentest", "get_failures_by_state", nil, ft),
		markUnprocessedFailureTerminalFn:  temporalutil.NewExecuteActivityFunc[markUnprocessedFailureTerminalArgs, markUnprocessedFailureTerminalResult]("screentest", "mark_unprocessed_failure_terminal", nil, ft),
		sumAgentClassificationTokensFn:    temporalutil.NewExecuteActivityFunc[sumAgentClassificationTokensArgs, sumAgentClassificationTokensResult]("screentest", "sum_agent_classification_tokens", nil, ft),
		getCanonicalCategoryFn:            temporalutil.NewExecuteActivityFunc[getCanonicalCategoryArgs, getCanonicalCategoryResult]("screentest", "get_canonical_category", nil, ft),
	}
}

func TestHashClampedScreenTestWorkflowIDReplaysPreMarkerHistory(t *testing.T) {
	workflowID := strings.Repeat("workflow-id-", 100)
	nodes := []string{"node-001", "node-003"}
	legacyID := generateWorkflowIDWithSlurmNodes(workflowID, nodes)

	replayPreMarkerWorkflow(t, func(ctx workflow.Context) error {
		got := screenTestWorkflowIDWithNodes(ctx, true, workflowID, nodes, postgresWorkflowIDBoundInWorkflow(ctx))
		if got != legacyID {
			return fmt.Errorf("pre-marker workflow ID = %q, want legacy ID %q", got, legacyID)
		}
		return nil
	})
}

func TestUnexpectedValidatorHostnameReplaysPreMarkerHistory(t *testing.T) {
	replayPreMarkerWorkflow(t, func(ctx workflow.Context) error {
		group := tracker.NodeGroup{Nodes: []string{"node-a"}}
		nodes := map[string]tracker.NodeResult{"node-a": {}, "node-b": {}}
		var validator ValidatorResult
		filterUnexpectedValidatorNodes(ctx, &group, nodes, &validator)
		if _, ok := nodes["node-b"]; !ok || len(validator.NonFatalErrors) != 0 {
			return fmt.Errorf("pre-marker result changed: nodes %v, warnings %v", nodes, validator.NonFatalErrors)
		}
		return nil
	})
}

func replayPreMarkerWorkflow(t *testing.T, wf func(workflow.Context) error) {
	t.Helper()
	workflowName := t.Name()
	replayer := temporalworker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: workflowName})

	history := &historypb.History{Events: []*historypb.HistoryEvent{
		{
			EventId:   1,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
					WorkflowType: &commonpb.WorkflowType{Name: workflowName},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: "screentest-replay"},
				},
			},
		},
		{
			EventId:   2,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
				WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{},
			},
		},
		{
			EventId:   3,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		},
		{
			EventId:   4,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
				WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
					ScheduledEventId: 2,
					StartedEventId:   3,
				},
			},
		},
		{
			EventId:   5,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
				WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
					WorkflowTaskCompletedEventId: 4,
				},
			},
		},
	}}

	if err := replayer.ReplayWorkflowHistory(
		temporallog.NewStructuredLogger(slogt.New(t)),
		history,
	); err != nil {
		t.Fatalf("replaying pre-marker workflow: %v", err)
	}
}

// TestWorkflowHistoriesReplay replays workflow histories against the current workflow
// code to detect non-determinism regressions (e.g. TMPRL1100).
//
// Export a history from the Temporal UI: Workflows -> select a run -> Download History.
//
// Usage:
//
//	bazel test //modules/screentest:screentest_test \
//	  --test_filter=TestWorkflowHistoriesReplay \
//	  --test_env=SCREENTEST_REPLAY_HISTORIES_DIR=/path/to/histories \
//	  --test_output=streamed
//
// The test skips when SCREENTEST_REPLAY_HISTORIES_DIR is not set. A downstream
// runtime composition must provide ReplayTestRuntimeBuilder for native histories.
func TestWorkflowHistoriesReplay(t *testing.T) {
	dir := os.Getenv(historiesEnvVar)
	if dir == "" {
		t.Skipf("set %s to a directory of *_events.json files to run replay checks", historiesEnvVar)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read histories dir: %v", err)
	}

	var jsonFiles []os.DirEntry
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".json" {
			jsonFiles = append(jsonFiles, e)
		}
	}
	if len(jsonFiles) == 0 {
		t.Skipf("no *.json files in %s", dir)
	}

	mod := newReplayModule(t)
	replayer, err := temporalworker.NewWorkflowReplayerWithOptions(temporalworker.WorkflowReplayerOptions{
		DataConverter:      temporalcodec.NewHistoryDataConverter(),
		ContextPropagators: []workflow.ContextPropagator{tenantcontext.NewPropagator(), identity.NewPropagator()},
	})
	if err != nil {
		t.Fatalf("create replayer: %v", err)
	}
	replayer.RegisterWorkflowWithOptions(mod.ScreenTestOrchestrationWorkflow,
		workflow.RegisterOptions{Name: ScreenTestOrchestrationWorkflowName})
	replayer.RegisterWorkflowWithOptions(mod.PhaseRunnerWorkflow,
		workflow.RegisterOptions{Name: ScreenTestPhaseWorkflowName})
	replayer.RegisterWorkflowWithOptions(mod.AgentClassificationFanOutWorkflow,
		workflow.RegisterOptions{Name: AgentClassificationFanOutWorkflowName})
	replayer.RegisterWorkflowWithOptions(mod.RunAgentClassificationWorkflow,
		workflow.RegisterOptions{Name: AgentClassificationWorkflowName})
	replayer.RegisterWorkflowWithOptions(mod.ScreenTestRunAnalysisWorkflow,
		workflow.RegisterOptions{Name: ScreenTestRunAnalysisWorkflowName})

	for _, entry := range jsonFiles {
		t.Run(entry.Name(), func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			if err != nil {
				t.Fatalf("read file: %v", err)
			}
			hist, err := temporalclient.HistoryFromJSON(bytes.NewReader(data), temporalclient.HistoryJSONOptions{})
			if err != nil {
				t.Fatalf("parse history: %v", err)
			}
			execution, err := replayOriginalExecution(hist, filepath.Join(dir, entry.Name()))
			if err != nil {
				t.Fatalf("read execution metadata: %v", err)
			}
			if err = replayer.ReplayWorkflowHistoryWithOptions(temporallog.NewStructuredLogger(slogt.New(t)), hist,
				temporalworker.ReplayWorkflowHistoryOptions{OriginalExecution: execution}); err != nil {
				t.Fatalf("replay failed: %v", err)
			}
		})
	}
}

// Replay needs the recorded execution ID because child workflow IDs derive from it.
// Resolve cache symlinks to retain the current run ID, including after retries.
func replayOriginalExecution(hist *historypb.History, path string) (workflow.Execution, error) {
	if len(hist.GetEvents()) == 0 || hist.Events[0].GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
		return workflow.Execution{}, fmt.Errorf("history must begin with WorkflowExecutionStarted")
	}
	started := hist.Events[0].GetWorkflowExecutionStartedEventAttributes()
	if started.GetWorkflowId() == "" {
		return workflow.Execution{}, fmt.Errorf("history is missing its workflow ID")
	}
	source, err := filepath.EvalSymlinks(path)
	if err != nil {
		return workflow.Execution{}, fmt.Errorf("resolve history source: %w", err)
	}
	name := filepath.Base(source)
	runID, ok := strings.CutPrefix(name, "history-")
	if !ok || !strings.HasSuffix(runID, ".json") {
		return workflow.Execution{}, fmt.Errorf("history filename must contain the current run ID: %q", name)
	}
	runID = strings.TrimSuffix(runID, ".json")
	if _, err := uuid.Parse(runID); err != nil {
		return workflow.Execution{}, fmt.Errorf("invalid current run ID: %w", err)
	}
	return workflow.Execution{ID: started.WorkflowId, RunID: runID}, nil
}

func TestReplayOriginalExecution(t *testing.T) {
	const runID = "5f417ae4-dc41-48a3-9abb-268f8a1b474e"
	path := filepath.Join(t.TempDir(), "history-"+runID+".json")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "0.json")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	started := &historypb.WorkflowExecutionStartedEventAttributes{WorkflowId: "recorded-workflow"}
	hist := &historypb.History{Events: []*historypb.HistoryEvent{{
		EventType:  enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: started},
	}}}
	got, err := replayOriginalExecution(hist, link)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "recorded-workflow" || got.RunID != runID {
		t.Fatalf("execution = %+v", got)
	}
	started.WorkflowId = ""
	if _, err := replayOriginalExecution(hist, link); err == nil {
		t.Fatal("accepted absent workflow ID")
	}
	if _, err := replayOriginalExecution(&historypb.History{}, link); err == nil {
		t.Fatal("accepted absent start event")
	}
}

func TestReplayModulePhaseAndDispatchBindings(t *testing.T) {
	m := newReplayModule(t)
	if m.insertPhaseTemporalRunFn == nil || m.checkpointNodeGroupBatchInsertFn == nil || m.checkpointNodeGroupRunUpdateFn == nil || m.dispatchRunAnalysisFn == nil {
		t.Fatal("replay module omits phase or dispatch activity bindings")
	}
}
