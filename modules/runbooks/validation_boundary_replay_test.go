// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	report "github.com/dsx-ai-factory/remediation-orchestrator/sdk/testreport"
	workerimpl "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	validationBoundaryActivity = "validation-boundary/execute"
	validationBoundaryWorkflow = "validation-boundary/workflow"
)

// Replay synthetic parent recordings against the production adapters. The
// protected histories retain command payloads and terminal outcomes externally.
func TestValidationBoundaryRecordedHistory(t *testing.T) {
	t.Parallel()
	directory := os.Getenv("VALIDATION_BOUNDARY_HISTORY_DIR")
	if directory == "" {
		t.Skip("set VALIDATION_BOUNDARY_HISTORY_DIR to replay protected baseline histories")
	}
	scenarios := []string{"dcgm-direct", "dcgm-publication", "dcgm-publication-failure", "dcgm-cancel", "dcgm-legacy", "snst", "snst-failure", "snst-suite", "nvssvt-explicit", "nvssvt-default", "single-node", "single-node-no-snst", "single-node-failfast", "mnst-iperf", "mnst-nvlink", "mnst-model", "dcgm-workflow-cancel", "host-sdl", "host-llmb-pytorch", "host-llmb-grok", "host-llmb-nemotron"}
	for _, scenario := range scenarios {
		t.Run(scenario, func(t *testing.T) {
			scenarioDirectory := directory
			if scenario == "dcgm-workflow-cancel" {
				scenarioDirectory = os.Getenv("VALIDATION_CANCELLATION_HISTORY_DIR")
			}
			if strings.HasPrefix(scenario, "host-") {
				scenarioDirectory = os.Getenv("VALIDATION_HOST_HISTORY_DIR")
			}
			if scenarioDirectory == "" {
				t.Fatal("required scenario history directory is missing")
			}
			filename := filepath.Join(scenarioDirectory, scenario+".json")
			data, err := os.ReadFile(filename)
			if err != nil {
				t.Fatal(err)
			}
			history := &historypb.History{}
			if err := protojson.Unmarshal(data, history); err != nil {
				t.Fatal(err)
			}
			var expected []command.ExecuteCommandArgs
			for _, event := range history.Events {
				attributes := event.GetActivityTaskScheduledEventAttributes()
				if attributes == nil || attributes.GetActivityType().GetName() != validationBoundaryActivity {
					continue
				}
				var invocation command.ExecuteCommandArgs
				if err := converter.GetDefaultDataConverter().FromPayloads(attributes.Input, &invocation); err != nil {
					t.Fatal(err)
				}
				expected = append(expected, invocation)
			}
			if len(expected) == 0 {
				t.Fatal("history has no host commands")
			}
			outcomeData, readErr := os.ReadFile(filename + ".outcome")
			if readErr != nil {
				t.Fatal(readErr)
			}
			var wantOutcome validationBoundaryOutcome
			if decodeErr := json.Unmarshal(outcomeData, &wantOutcome); decodeErr != nil {
				t.Fatal(decodeErr)
			}
			if strings.HasPrefix(scenario, "host-") {
				var verdict SingleNodeValidationResult
				if err := json.Unmarshal(wantOutcome.Result, &verdict); err != nil || wantOutcome.Error != "" || !verdict.Healthy || len(verdict.TestOutputs) != 1 {
					t.Fatalf("parent did not complete host route: %+v", wantOutcome)
				}
			}
			if scenario == "dcgm-workflow-cancel" {
				if !wantOutcome.Canceled || string(wantOutcome.Result) != "null" {
					t.Fatalf("parent did not reach true cancellation: %+v", wantOutcome)
				}
				requested := false
				for _, event := range history.Events {
					if event.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
						requested = true
					}
				}
				if !requested {
					t.Fatal("parent history has no workflow cancellation request")
				}
			}
			var gotOutcome *validationBoundaryOutcome
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(validationBoundaryReplayWorkflow(scenario, expected, func(o validationBoundaryOutcome) { gotOutcome = &o }), workflow.RegisterOptions{Name: validationBoundaryWorkflow})
			started := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			if err := replayer.ReplayWorkflowHistoryWithOptions(temporallog.NewStructuredLogger(slogt.New(t)), history, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: started.GetWorkflowId(), RunID: started.GetOriginalExecutionRunId()}}); err != nil {
				t.Fatal(err)
			}
			if gotOutcome == nil || !reflect.DeepEqual(*gotOutcome, wantOutcome) {
				t.Fatalf("observable outcome differs: got=%+v want=%+v", gotOutcome, wantOutcome)
			}
			t.Logf("replayed %s: %d commands, %d events", scenario, len(expected), len(history.Events))
		})
	}
}

type validationBoundaryReplayExecutor struct {
	*commandtest.MockCommandExecutor
	expected []command.ExecuteCommandArgs
	calls    int
	mismatch error
}

func (e *validationBoundaryReplayExecutor) ExecuteCommand(ctx workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	if e.expected != nil && (e.calls >= len(e.expected) || !reflect.DeepEqual(a, e.expected[e.calls])) {
		e.mismatch = fmt.Errorf("host command %d differs from parent", e.calls)
		return nil, e.mismatch
	}
	e.calls++
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}})
	var result command.ExecuteCommandResult
	err := workflow.ExecuteActivity(ctx, validationBoundaryActivity, a).Get(ctx, &result)
	return &result, err
}

type validationBoundaryOutcome struct {
	Result   json.RawMessage
	Error    string
	Mismatch string `json:",omitempty"`
	Canceled bool   `json:",omitempty"`
}

func validationBoundaryPublish(_ context.Context, a dcgmPublicationArgs) (*dcgmPublicationResult, error) {
	if _, err := marshalDCGMStoredResult(a); err != nil {
		return nil, err
	}
	return &dcgmPublicationResult{Path: string(a.TestID)}, nil
}

func validationBoundaryReplayWorkflow(scenario string, expected []command.ExecuteCommandArgs, observed func(validationBoundaryOutcome)) func(workflow.Context) error {
	return func(ctx workflow.Context) error {
		ctx, _ = withTestID(ctx, "validation-boundary")
		e := &validationBoundaryReplayExecutor{MockCommandExecutor: commandtest.NewMockCommandExecutor(nil), expected: expected}
		image := &ImageConfig{Host: "registry.example.test", Org: "sample", Team: "sample", Name: "validation", Tag: "stable"}
		config := &ClusterConfig{ScreenTestImage: image, DcgmImage: image, FeatureFlags: []string{FeatureFlagNvssvt, FeatureFlagSnstEnabled, FeatureFlagSnstNccl}, NvssvtTests: []string{"synthetic-first", "synthetic-second"}}
		node := &noderegistry.DatacenterNode{DatacenterNodeID: "node-1", Hostname: "node-1"}
		node.Sync.Status = noderegistry.SyncStatusCurrent
		m := &Module{
			nvssvtProfile: os.Getenv("RUNBOOKS_NVSSVT_PROFILE"), snstPrologScript: os.Getenv("RUNBOOKS_SNST_PROLOG_SCRIPT"), snstLlmbNemotronScript: os.Getenv("RUNBOOKS_SNST_LLMB_NEMOTRON_SCRIPT"),
			artifactoryRegistryHost: os.Getenv("RUNBOOKS_ARTIFACTORY_REGISTRY_HOST"), artifactoryRegistryLogin: os.Getenv("RUNBOOKS_ARTIFACTORY_REGISTRY_LOGIN"),
			nvcrRegistryHost: os.Getenv("RUNBOOKS_NVCR_REGISTRY_HOST"), nvcrRegistryLogin: os.Getenv("RUNBOOKS_NVCR_REGISTRY_LOGIN"), ssh: e, command: e, nodeRegistry: &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{node}},
		}
		m.wfrunExecImpl = func(ctx workflow.Context, _ *Module, a *wfrunExecArgs) (*wfrunExecResult, error) {
			raw, err := json.Marshal(a.options)
			if err != nil {
				return nil, err
			}
			r, err := e.ExecuteCommand(ctx, command.ExecuteCommandArgs{NodeID: string(a.nodeID), Command: "synthetic-wfrun", Args: []string{string(raw)}})
			if err != nil {
				return nil, err
			}
			// The historical mock decoded the producer struct. Apply that same
			// normalization before comparing the frozen outcome, as real wfrun does.
			var parsed report.LegacyReport
			if err := json.Unmarshal([]byte(r.Stdout), &parsed); err != nil {
				return nil, err
			}
			return &wfrunExecResult{resultsReport: (*report.Report)(&parsed)}, nil
		}
		m.createDirectoryImpl = func(ctx workflow.Context, _ *Module, a *CreateDirectoryArgs) (*CreateDirectoryResult, error) {
			_, err := e.ExecuteCommand(ctx, command.ExecuteCommandArgs{NodeID: string(a.nodeID), Command: "synthetic-directory", Args: []string{a.dirPath}})
			return &CreateDirectoryResult{}, err
		}
		m.validateHostPresentImpl = func(ctx workflow.Context, _ *Module, a *validateHostPresentArgs) (*validateHostPresentResult, error) {
			_, err := e.ExecuteCommand(ctx, command.ExecuteCommandArgs{NodeID: string(a.nodeID), Command: "synthetic-present"})
			return &validateHostPresentResult{}, err
		}
		m.snstTestImpl = snstTest
		m.snstValidationImpl = snstValidationImpl
		m.nvssvtTestImpl = nvssvtTest
		m.nvssvtValidationImpl = nvssvtValidationImpl
		m.testSuiteGb200Impl = testSuiteGb200Impl
		m.dcgmValidationImpl = dcgmValidationImpl
		m.mnstConfig = &MNSTConfig{Iperf: MNSTIperfConfig{OrchestratorNode: "node-1", OrchestratorImage: "synthetic-image", IperfImage: "synthetic-image"}, Nvlink: MNSTNVLinkConfig{OrchestratorNode: "node-1", OrchestratorImage: "synthetic-image", WfrunTimeout: "1m"}, Megatron: MNSTMegatronConfig{OrchestratorNode: "node-1", OrchestratorImage: "synthetic-image", WfrunTimeout: "1m"}}
		var result any
		var err error
		switch scenario {
		case "host-sdl", "host-llmb-pytorch", "host-llmb-grok", "host-llmb-nemotron":
			storage, storeErr := objectstore.NewModule("objectstore", &objectstore.ModuleConfig{Backend: "gcs", BucketName: "synthetic"}, workerimpl.NewMockWorker())
			if storeErr != nil {
				return storeErr
			}
			m.objectstore = storage
			config.ScontrolNodeID = "orchestrator"
			config.HobbitsPath = "/tmp/synthetic-validation"
			config.SnstSlurmReservation = "synthetic-reservation"
			feature := map[string]string{"host-sdl": FeatureFlagSnstSdl, "host-llmb-pytorch": FeatureFlagSnstLlmbPytorch, "host-llmb-grok": FeatureFlagSnstLlmbGrok, "host-llmb-nemotron": FeatureFlagSnstLlmbNemotron}[scenario]
			healthy, outputs, hostErr := m.executeTestByFeatureFlag(ctx, feature, &SingleNodeValidationArgs{config: config, nodeID: "node-1", performSnst: true})
			result = &SingleNodeValidationResult{Healthy: healthy, TestOutputs: outputs}
			err = hostErr

		case "dcgm-direct", "dcgm-publication", "dcgm-publication-failure", "dcgm-cancel", "dcgm-workflow-cancel":
			if strings.HasPrefix(scenario, "dcgm-publication") {
				m.objectstore = &objectstore.Module{}
				m.publishDCGMResultFn = temporalutil.NewExecuteActivityFunc("runbooks", "publish_dcgm_result", validationBoundaryPublish, dcgmPublicationTimeout, temporalutil.WithActivityRetryPolicy(dcgmPublicationRetryPolicy()))
			}
			result, err = dcgmValidationImpl(ctx, m, &DcgmValidationArgs{config: config, nodeID: "node-1", runLevel: 2, publishResults: strings.HasPrefix(scenario, "dcgm-publication")})
		case "dcgm-legacy":
			result, err = dcgmValidationLegacyImpl(ctx, m, &DcgmValidationArgs{config: config, nodeID: "node-1", runLevel: 2})
		case "snst", "snst-failure":
			result, err = snstTest(ctx, m, &SnstTestArgs{config: config, nodeID: "node-1", testName: SnstTestNccl, timeout: time.Minute, imageConfig: image})
		case "snst-suite":
			result, err = snstValidationImpl(ctx, m, &SnstValidationArgs{config: config, nodeID: "node-1"})
		case "nvssvt-explicit", "nvssvt-default":
			if scenario == "nvssvt-default" {
				config.NvssvtTests = nil
			}
			result, err = nvssvtValidationImpl(ctx, m, &NvssvtValidationArgs{config: config, nodeID: "node-1"})
		case "single-node", "single-node-no-snst", "single-node-failfast":
			config.FeatureFlags = []string{FeatureFlagNvssvt, FeatureFlagSnstNccl, FeatureFlagNvssvt, "synthetic-unknown"}
			result, err = singleNodeValidationImpl(ctx, m, &SingleNodeValidationArgs{config: config, nodeID: "node-1", performSnst: scenario != "single-node-no-snst", failFast: scenario == "single-node-failfast"})
		case "mnst-iperf":
			result, err = MNSTIperfTestImpl(ctx, m, &MNSTIperfArgs{ClusterConfig: config, Hosts: []*noderegistry.DatacenterNode{node}}, nil)
		case "mnst-nvlink":
			result, err = MNSTNVLinkTestImpl(ctx, m, &MNSTNVLinkArgs{ClusterConfig: config, Hosts: []*noderegistry.DatacenterNode{node}}, nil)
		case "mnst-model":
			result, err = MNSTMegatronTestImpl(ctx, m, &MNSTMegatronArgs{ClusterConfig: config, Hosts: []*noderegistry.DatacenterNode{node}}, nil)
		}
		raw, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			return marshalErr
		}
		outcome := validationBoundaryOutcome{Result: raw, Canceled: scenario == "dcgm-workflow-cancel" && temporal.IsCanceledError(err)}
		if err != nil {
			outcome.Error = err.Error()
		}
		if e.mismatch != nil {
			outcome.Mismatch = e.mismatch.Error()
		}
		if expected != nil && e.calls != len(expected) {
			outcome.Mismatch = fmt.Sprintf("commands consumed=%d expected=%d", e.calls, len(expected))
		}
		observed(outcome)
		if outcome.Mismatch != "" {
			return fmt.Errorf("%s", outcome.Mismatch)
		}
		return nil
	}
}

// TestSingleNodeValidationReplaysSkipSSHMountBeforeVersionMarker verifies that
// an existing validation which opted in before the fix retains its historical
// per-suite options. New runs use the versioned forwarding path.
func TestSingleNodeValidationReplaysSkipSSHMountBeforeVersionMarker(t *testing.T) {
	t.Parallel()
	const (
		workflowName = "single-node-skip-ssh-mount-replay"
		queue        = "single-node-skip-ssh-mount-replay"
	)
	history := &historypb.History{Events: []*historypb.HistoryEvent{
		dcgmReplayStartedEvent(1, workflowName, queue),
		dcgmReplayWorkflowTaskScheduledEvent(2),
		dcgmReplayWorkflowTaskStartedEvent(3),
		dcgmReplayWorkflowTaskCompletedEvent(4, 2, 3),
		dcgmReplayActivityScheduledEvent(t, 5, 4, queue, "synthetic-snst", nil),
		dcgmReplayActivityStartedEvent(6, 5),
		dcgmReplayActivityCompletedEvent(t, 7, 5, 6, nil),
		dcgmReplayWorkflowTaskScheduledEvent(8),
		dcgmReplayWorkflowTaskStartedEvent(9),
		dcgmReplayWorkflowTaskCompletedEvent(10, 8, 9),
		dcgmReplayActivityScheduledEvent(t, 11, 10, queue, "synthetic-nvssvt", nil),
		dcgmReplayActivityStartedEvent(12, 11),
		dcgmReplayActivityCompletedEvent(t, 13, 11, 12, nil),
		dcgmReplayWorkflowTaskScheduledEvent(14),
		dcgmReplayWorkflowTaskStartedEvent(15),
		dcgmReplayWorkflowTaskCompletedEvent(16, 14, 15),
		dcgmReplayWorkflowCompletedEvent(17, 16),
	}}

	module := &Module{}
	module.validateHostPresentImpl = func(workflow.Context, *Module, *validateHostPresentArgs) (*validateHostPresentResult, error) {
		return &validateHostPresentResult{}, nil
	}
	module.snstValidationImpl = func(ctx workflow.Context, _ *Module, args *SnstValidationArgs) (*SnstValidationResult, error) {
		if args.config.IsFeatureEnabled(FeatureFlagWfrunSkipSSHMount) {
			return nil, fmt.Errorf("SNST options changed during replay")
		}
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		if err := workflow.ExecuteActivity(ctx, "synthetic-snst", nil).Get(ctx, nil); err != nil {
			return nil, err
		}
		return &SnstValidationResult{Healthy: true}, nil
	}
	module.testSuiteGb200Impl = func(ctx workflow.Context, _ *Module, args *TestSuiteGb200Args) (*TestSuiteGb200Result, error) {
		if args.config.IsFeatureEnabled(FeatureFlagWfrunSkipSSHMount) {
			return nil, fmt.Errorf("NVSSVT options changed during replay")
		}
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		if err := workflow.ExecuteActivity(ctx, "synthetic-nvssvt", nil).Get(ctx, nil); err != nil {
			return nil, err
		}
		return &TestSuiteGb200Result{Healthy: true}, nil
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		config := &ClusterConfig{FeatureFlags: []string{FeatureFlagSnstNccl, FeatureFlagNvssvt, FeatureFlagWfrunSkipSSHMount}}
		result, err := singleNodeValidationImpl(ctx, module, &SingleNodeValidationArgs{config: config, nodeID: "synthetic-node", failFast: true, performSnst: true})
		if err != nil {
			return err
		}
		if !result.Healthy {
			return fmt.Errorf("validation did not remain healthy")
		}
		return nil
	}, workflow.RegisterOptions{Name: workflowName})
	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), history); err != nil {
		t.Fatalf("replay opted-in workflow before marker: %v", err)
	}
}
