// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"reflect"
	"testing"
	"testing/fstest"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func TestPhaseRunnerPreservesReadableResultFile(t *testing.T) {
	const body = `{"record_id":"record-1"}`
	file := scriptrt.NewFile("record.json", "results", "records/record-1.json")
	file.Size = int64(len(body))
	entrypoint, err := loadValidatorContractEntrypoint(t, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name          string
		passed        bool
		status        HostStatus
		failureReason string
	}{
		{name: "passed", passed: true, status: HostStatusPassed},
		{name: "failed", passed: false, status: HostStatusFailed, failureReason: "diagnostic failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			value, err := scriptrt.ToStarValue(runtime, scriptrt.MakeStarValue("", map[string]any{
				"result": test.passed, "result_record": file,
				"failure_reason": test.failureReason, "non_fatal_errors": []string{"diagnostic warning"},
			}), "validator_result")
			if err != nil {
				t.Fatal(err)
			}
			returned, err := scriptrt.FromStarValue(value)
			if err != nil {
				t.Fatal(err)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterWorkflowWithOptions(func(workflow.Context) (any, error) {
				return returned, nil
			}, workflow.RegisterOptions{Name: entrypoint.WorkflowName()})
			var child workflow.ChildWorkflowFuture
			var checkpoints []checkpointNodeGroupRunUpdateArgs
			insert := func(context.Context, insertPhaseTemporalRunArgs) (*insertPhaseTemporalRunResult, error) {
				return &insertPhaseTemporalRunResult{}, nil
			}
			batchInsert := func(context.Context, checkpointNodeGroupBatchInsertArgs) (*checkpointNodeGroupBatchInsertResult, error) {
				return &checkpointNodeGroupBatchInsertResult{IDs: map[string]int64{"group-1": 1}}, nil
			}
			checkpoint := func(_ context.Context, args checkpointNodeGroupRunUpdateArgs) (*checkpointNodeGroupRunUpdateResult, error) {
				checkpoints = append(checkpoints, args)
				return &checkpointNodeGroupRunUpdateResult{}, nil
			}
			recordEvent := func(context.Context, history.RecordEventArgs) (*history.RecordEventResult, error) {
				return &history.RecordEventResult{}, nil
			}
			for name, fn := range map[string]any{
				"screentest/insert_phase_temporal_run":          insert,
				"screentest/checkpoint_node_group_batch_insert": batchInsert,
				"screentest/checkpoint_node_group_run_update":   checkpoint,
				"screentest/record_event":                       recordEvent,
			} {
				env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
			}
			m := &Module{
				Worker: worker.NewMockWorker(),
				wfOps: WorkflowOps{
					GetEntrypointFn: func(workflow.Context, scriptrt.EntrypointType, string, string) (*scriptrt.Entrypoint, error) {
						return entrypoint, nil
					},
					ExecuteChildWorkflowFn: func(ctx workflow.Context, req core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error) {
						child = workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: req.WorkflowID}), req.WorkflowName)
						var execution workflow.Execution
						if startErr := child.GetChildWorkflowExecution().Get(ctx, &execution); startErr != nil {
							return nil, startErr
						}
						return &core.ChildWorkflowResult{WorkflowID: execution.ID, RunID: execution.RunID, Future: child}, nil
					},
					QueryWorkflowResultFn: func(ctx workflow.Context, _, _, _, _ string, _ bool) (any, error) {
						// Decode without a concrete type, as the production query activity does.
						var result any
						queryErr := child.Get(ctx, &result)
						if queryErr == nil {
							fields, ok := result.(map[string]any)
							if !ok {
								t.Errorf("child result = %T, want Temporal-decoded map", result)
							} else if _, ok := fields["result_record"].(map[string]any); !ok {
								t.Errorf("child result_record = %T, want untyped file metadata", fields["result_record"])
							}
						}
						return result, queryErr
					},
				},
				insertPhaseTemporalRunFn:         temporalutil.NewExecuteActivityFunc("screentest", "insert_phase_temporal_run", insert, temporalutil.DefaultFastTimeout),
				checkpointNodeGroupBatchInsertFn: temporalutil.NewExecuteActivityFunc("screentest", "checkpoint_node_group_batch_insert", batchInsert, temporalutil.DefaultFastTimeout),
				checkpointNodeGroupRunUpdateFn:   temporalutil.NewExecuteActivityFunc("screentest", "checkpoint_node_group_run_update", checkpoint, temporalutil.DefaultFastTimeout),
				recordEventFn:                    temporalutil.NewExecuteActivityFunc("screentest", "record_event", recordEvent, temporalutil.DefaultFastTimeout),
			}
			env.ExecuteWorkflow(m.PhaseRunnerWorkflow, PhaseRunInput{
				ScreenTestRunID: "file-result-run",
				Groups:          []*tracker.NodeGroup{{ID: "group-1", Nodes: []string{"node-1"}}},
				PhaseName:       "single",
				Options: ScreenTestOptions{
					ScriptName: entrypoint.ScriptName(), EntrypointName: entrypoint.Name(),
					FixedPhaseConfigs: []FixedPhaseConfig{{PhaseName: "single", PhaseType: fixedPhaseTypeSingle}},
				},
			})
			if workflowErr := env.GetWorkflowError(); workflowErr != nil {
				t.Fatal(workflowErr)
			}
			var phaseResult PhaseRunResult
			if resultErr := env.GetWorkflowResult(&phaseResult); resultErr != nil {
				t.Fatal(resultErr)
			}
			if phaseResult.DispatchPublication != nil {
				t.Fatalf("ordinary validator returned dispatch publication metadata: %+v", phaseResult.DispatchPublication)
			}
			result := phaseResult.Results["group-1"].ValidatorResult
			if result == nil || result.Result != test.passed || result.ResultRecord == nil || *result.ResultRecord != *file {
				t.Fatalf("phase result = %+v, want original file reference and verdict %v", result, test.passed)
			}
			if result.FailureReason != test.failureReason || !reflect.DeepEqual(result.NonFatalErrors, []string{"diagnostic warning"}) {
				t.Fatalf("phase result lost validator details: %+v", result)
			}
			if len(checkpoints) != 2 {
				t.Fatalf("checkpoint count = %d, want start and completion", len(checkpoints))
			}
			completion := checkpoints[1]
			if completion.Status != ScreenTestRunStatusCompleted || completion.TestStatus != test.status {
				t.Fatalf("completion checkpoint = %+v, want completed with %s", completion, test.status)
			}
			var persisted ValidatorResult
			if decodeErr := json.Unmarshal(completion.ValidatorResult, &persisted); decodeErr != nil {
				t.Fatal(decodeErr)
			}
			expectedCheckpoint := *result
			expectedCheckpoint.ResultRecord = nil
			if !reflect.DeepEqual(persisted, expectedCheckpoint) {
				t.Fatalf("checkpoint result = %+v, want verdict details without a file reference: %+v", persisted, expectedCheckpoint)
			}
			var fields map[string]json.RawMessage
			if decodeErr := json.Unmarshal(completion.ValidatorResult, &fields); decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if _, present := fields["result_record"]; present {
				t.Fatalf("checkpoint contains result_record: %s", completion.ValidatorResult)
			}
			if bytes.Contains(completion.ValidatorResult, []byte(file.FileSourceInternalID)) {
				t.Fatalf("checkpoint contains the file's internal source ID: %s", completion.ValidatorResult)
			}
			registry := scriptrt.NewFileSourceRegistry()
			registry.Register("results", scriptrt.FileSourceFromFS(fstest.MapFS{
				"records/record-1.json": &fstest.MapFile{Data: []byte(body)},
			}))
			reader, err := result.ResultRecord.Open(scriptrt.WithFileSourceRegistry(t.Context(), registry))
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			got, err := io.ReadAll(reader)
			if err != nil || string(got) != body {
				t.Fatalf("result document = %q, %v; want %q", got, err, body)
			}
		})
	}
}

func TestValidatorResultWithoutFileKeepsExistingShape(t *testing.T) {
	data, err := json.Marshal(ValidatorResult{Result: true})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if decodeErr := json.Unmarshal(data, &fields); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	if _, present := fields["result_record"]; present {
		t.Fatalf("result without a file added result_record: %s", data)
	}
}
