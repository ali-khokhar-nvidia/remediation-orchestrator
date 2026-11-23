// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestDispatchWorkflowNamingIncludesValidatorEntrypoint(t *testing.T) {
	naming := screenTestWorkflowNaming{PipelineName: "example_pipeline", PhaseName: "smoke"}
	timestamp := func() int64 { return 1234567890 }
	seen := map[string]bool{}
	for _, entrypoint := range []string{"screen_test_dispatch", "screen_test_alternative"} {
		got := generateScreenTestWorkflowIDWithTimestamp(naming, "example.star", entrypoint, timestamp)
		want := "screen-test-example_pipeline-example.star-" + entrypoint + "-smoke-1234567890"
		if got != want || seen[got] {
			t.Fatalf("workflow ID = %q, want distinct ID %q", got, want)
		}
		seen[got] = true
	}
	for _, prefix := range []string{"", "custom"} {
		got := generateScreenTestWorkflowIDWithTimestamp(screenTestWorkflowNaming{Prefix: prefix}, "example.star", "screen_test_dispatch", timestamp)
		if prefix == "" {
			prefix = "example.star"
		}
		if want := "screen-test-" + prefix + "-screen_test_dispatch-1234567890"; got != want {
			t.Errorf("ordinary workflow ID = %q, want unchanged %q", got, want)
		}
	}
}

func TestTouchlessSeamForwardsGateSubsetLaunchArgs(t *testing.T) {
	for _, multitenant := range []bool{false, true} {
		t.Run(fmt.Sprintf("multitenant_%t", multitenant), func(t *testing.T) {
			testTouchlessSeamForwardsGateSubsetLaunchArgs(t, multitenant)
		})
	}
}

func testTouchlessSeamForwardsGateSubsetLaunchArgs(t *testing.T, multitenant bool) {
	defaults := map[string]any{
		sharedresultstore.DispatchContractLaunchArg: "template",
		"dispatch_schema": "dispatch-contract/3.0.0",
		"results_format":  "maestro3.0,maestro2.0",
	}
	scriptID := uuid.New()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := &Module{
		tenantWorkflowExecutor: singleTenantWorkflowExecutor(),
		Worker:                 worker.NewMockWorker(),
		wfOps: WorkflowOps{HasEntrypointFn: func(_ workflow.Context, kind scriptrt.EntrypointType, scriptName, entrypointName string) (bool, error) {
			if kind != ScreenTestEntrypoint || scriptName != "screen.star" || entrypointName != createEntrypointName("contract") {
				t.Errorf("entrypoint lookup = (%q, %q, %q), want the resolved screen test", kind, scriptName, entrypointName)
			}
			return true, nil
		}},
		resolveScreenTestOptionsFn: temporalutil.NewExecuteActivityFunc[resolveScreenTestOptionsArgs, screenTestOptions](
			"screentest", "resolve_screen_test_options", nil, temporalutil.DefaultFastTimeout),
		executeScreenTestCanLaunchFn: temporalutil.NewExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult](
			"screentest", "execute_screen_test_can_launch_fn", nil, temporalutil.DefaultFastTimeout),
	}
	var resolveArgs resolveScreenTestOptionsArgs
	env.RegisterActivityWithOptions(
		func(_ context.Context, args resolveScreenTestOptionsArgs) (*screenTestOptions, error) {
			resolveArgs = args
			return &screenTestOptions{
				ScriptID:     scriptID,
				Contract:     ContractDispatch,
				LaunchArgs:   maps.Clone(defaults),
				PhaseConfigs: []*FixedPhaseConfig{{PhaseName: "Contract", PhaseType: fixedPhaseTypeSingle}},
				NodeLockMode: NodeLockAllOrNothing,
			}, nil
		},
		activity.RegisterOptions{Name: "screentest/resolve_screen_test_options"},
	)
	var gateArgs executeScreenTestCanLaunchFnArgs
	env.RegisterActivityWithOptions(
		func(_ context.Context, args executeScreenTestCanLaunchFnArgs) (*executeScreenTestCanLaunchFnResult, error) {
			gateArgs = args
			return &executeScreenTestCanLaunchFnResult{Hostnames: []string{"node-b"}}, nil
		},
		activity.RegisterOptions{Name: "screentest/execute_screen_test_can_launch_fn"},
	)
	var childOptions []ScreenTestOptions
	env.RegisterWorkflowWithOptions(
		func(_ workflow.Context, options ScreenTestOptions) error {
			childOptions = append(childOptions, options)
			return nil
		},
		workflow.RegisterOptions{Name: ScreenTestOrchestrationWorkflowName},
	)
	var resolved touchless.ResolvedScreenTest
	var launched bool
	var workflowID, contract string
	var workflowIDs []string
	var launchTimes []int64
	var accepted, builderHostnames []string
	var builderCalls int
	longSuite := strings.Repeat("s", MaxWorkflowIDLength)
	// This logical ID fits on its own; only the tenant prefix makes it long.
	nearLimitSuite := strings.Repeat("n", MaxWorkflowIDLength-len("screen-test-pipeline_spec_main-screen.star-"+createEntrypointName("contract")+"--1234567890"))
	suites := []string{"Custom smoke:1", "full", "Custom smoke:1", longSuite + "a", longSuite + "b", nearLimitSuite}
	pipelineNames := []string{"pipeline_spec_main", "pipeline_spec_main", "pipeline_main_live", "pipeline_spec_main", "pipeline_spec_main", "pipeline_spec_main"}
	const tenantPrefix = "tenant-a:f9915584-3ed1-4187-a027-0e233613290e:"
	if multitenant {
		m.tenantWorkflowExecutor = workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	}
	launchTags := []string{"pipeline-test", E2ETouchlessPipelineTag}
	var launchArgsFor pipeline.LaunchArgsFor = func(hostnames []string) (map[string]any, error) {
		builderCalls++
		builderHostnames = slices.Clone(hostnames)
		// The adapter transports an opaque contract; the dispatch builder owns
		// schema validation, while this payload exposes which nodes it receives.
		encoded, err := json.Marshal(map[string]any{"accepted_hostnames": hostnames})
		if err != nil {
			return nil, err
		}
		contract = string(encoded)
		return map[string]any{sharedresultstore.DispatchContractLaunchArg: contract}, nil
	}
	seam := TouchlessSeam{Module: m}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if multitenant {
			ctx = tenantcontext.WithTenantUUID(ctx, "f9915584-3ed1-4187-a027-0e233613290e")
			ctx = tenantcontext.WithTenantID(ctx, "tenant-a")
		}
		var err error
		resolved, err = seam.ResolveScreenTest(ctx, "screen.star", "contract")
		if err != nil {
			return err
		}
		for i, suite := range suites {
			launchTimes = append(launchTimes, workflow.Now(ctx).Unix())
			launched, workflowID, accepted, err = seam.LaunchScreenTest(ctx, touchless.ScreenTestLaunchArgs{
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: []string{"node-a", "node-b"}, Tags: launchTags,
					MaxParallelTests: 4, LaunchArgsFor: launchArgsFor, MinLaunchable: 1,
					PhaseName: suite, WorkflowIDPipelineName: pipelineNames[i],
				},
				Test: resolved,
			})
			if err != nil {
				return err
			}
			workflowIDs = append(workflowIDs, workflowID)
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("touchless seam launch: %v", err)
	}
	if resolveArgs.ScriptName != "screen.star" || resolveArgs.EntrypointName != createEntrypointName("contract") {
		t.Errorf("resolution args = %+v, want the requested screen test", resolveArgs)
	}
	if !resolved.DeclaresLaunchArg(sharedresultstore.DispatchContractLaunchArg) || !resolved.DeclaresLaunchArg("results_format") || resolved.DeclaresLaunchArg("undeclared") {
		t.Error("resolved seam metadata does not match the registered launch argument names")
	}
	validator, ok := resolved.Handle().(*Validator)
	if !ok || validator.scriptID != scriptID {
		t.Fatalf("resolved handle = %#v, want the validator with script ID %s", resolved.Handle(), scriptID)
	}
	if gateArgs.ScriptName != "screen.star" || gateArgs.WorkflowName != "contract" || !slices.Equal(gateArgs.Hostnames, []string{"node-a", "node-b"}) {
		t.Errorf("gate args = %+v, want the requested screen test and both nodes", gateArgs)
	}
	if !launched || workflowID == "" || len(childOptions) != len(suites) {
		t.Fatalf("launch = (%t, %q), child starts = %d; want %d independent children", launched, workflowID, len(childOptions), len(suites))
	}
	seenIDs := map[string]bool{}
	for i, id := range workflowIDs {
		if launchTimes[i] != launchTimes[0] {
			t.Fatalf("launch times = %v, want same-second suite launches", launchTimes)
		}
		wantID := fmt.Sprintf("screen-test-%s-screen.star-%s-%s-%d", pipelineNames[i], createEntrypointName("contract"), suites[i], launchTimes[i])
		if multitenant {
			wantID = tenantPrefix + wantID
		}
		wantID = ClampWorkflowID(wantID, MaxWorkflowIDLength)
		if len(id) > MaxWorkflowIDLength {
			t.Errorf("attempt %d workflow ID length = %d, want at most %d", i, len(id), MaxWorkflowIDLength)
		}
		if multitenant && !strings.HasPrefix(id, tenantPrefix) {
			t.Errorf("attempt %d workflow ID lost tenant scoping", i)
		}
		if seenIDs[id] || id != wantID {
			t.Errorf("attempt %d workflow ID = %q, want distinct readable ID %q", i, id, wantID)
		}
		seenIDs[id] = true
		wantPhase := suites[i]
		if phases := childOptions[i].FixedPhaseConfigs; len(phases) != 1 {
			t.Fatalf("attempt %d phases = %+v, want one fixed phase", i, phases)
		}
		if got := childOptions[i].FixedPhaseConfigs[0].PhaseName; got != wantPhase {
			t.Errorf("attempt %d phase = %q, want %q", i, got, wantPhase)
		}
	}
	wantAccepted := []string{"node-b"}
	if builderCalls != len(suites) || !slices.Equal(builderHostnames, wantAccepted) || !slices.Equal(accepted, wantAccepted) {
		t.Errorf("builder calls = %d, builder hostnames = %v, accepted = %v; want one call per attempt with %v", builderCalls, builderHostnames, accepted, wantAccepted)
	}
	got := childOptions[0]
	if len(got.FixedPhaseConfigs) != 1 || got.FixedPhaseConfigs[0].PhaseName != "Custom smoke:1" {
		t.Errorf("child phases = %+v, want the spec suite name verbatim", got.FixedPhaseConfigs)
	}
	if validator.phaseConfigs[0].PhaseName != "Contract" {
		t.Errorf("preset phase = %q, want unchanged Contract", validator.phaseConfigs[0].PhaseName)
	}
	if got.NodeSelection == nil || !slices.Equal(got.NodeSelection.ExplicitNodes, wantAccepted) {
		t.Errorf("child node selection = %+v, want the gate's accepted subset", got.NodeSelection)
	}
	wantArgs := maps.Clone(defaults)
	wantArgs[sharedresultstore.DispatchContractLaunchArg] = contract
	if contract == "" || !reflect.DeepEqual(got.LaunchArgs, wantArgs) {
		t.Errorf("child launch args = %v, want %v", got.LaunchArgs, wantArgs)
	}
	if got.MaxParallelTests != 4 || got.SieveConfig != nil || got.NodeLockMode != NodeLockAllOrNothing ||
		len(got.FixedPhaseConfigs) != 1 || got.FixedPhaseConfigs[0].PhaseType != fixedPhaseTypeSingle || !slices.Equal(got.Tags, launchTags) {
		t.Errorf("child options = %+v, want registered grouping and lock mode, sieve disabled, requested parallelism and tags", got)
	}
	if !reflect.DeepEqual(validator.launchArgs, defaults) {
		t.Errorf("validator defaults = %v, want unchanged %v", validator.launchArgs, defaults)
	}
}

func TestDispatchSuiteValidatorPreservesPresets(t *testing.T) {
	preset := &Validator{phaseConfigs: []*FixedPhaseConfig{{
		PhaseName: "Contract", PhaseType: fixedPhaseTypeSingle,
		PhaseSettings: map[string]any{"max_nodes": 8},
	}}}
	unchanged := dispatchSuiteValidator(preset, "")
	if unchanged != preset {
		t.Fatalf("empty phase override = %p, want the original preset", unchanged)
	}
	for _, suite := range []string{"smoke", "full"} {
		got := dispatchSuiteValidator(preset, suite)
		if got == preset || got.phaseConfigs[0] == preset.phaseConfigs[0] || got.phaseConfigs[0].PhaseName != suite ||
			!reflect.DeepEqual(got.phaseConfigs[0].PhaseSettings, preset.phaseConfigs[0].PhaseSettings) {
			t.Errorf("override = %+v, want an independent phase with preserved settings", got.phaseConfigs)
		}
	}
	if preset.phaseConfigs[0].PhaseName != "Contract" {
		t.Error("suite launch mutated the shared preset")
	}
}

func TestTouchlessSeamValidatesDispatchPresetDuringResolution(t *testing.T) {
	tests := []struct {
		name            string
		acceptsDispatch bool
		contract        ValidatorContract
		phases          []*FixedPhaseConfig
		recorded        bool
		wantError       string
	}{
		{name: "single dispatch phase", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}},
		{name: "missing dispatch phase", acceptsDispatch: true, contract: ContractDispatch, wantError: "requires one single-group phase"},
		{name: "nil dispatch phase", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{nil}, wantError: "requires one single-group phase"},
		{name: "grouped dispatch phase", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeIndividual}}, wantError: "requires one single-group phase"},
		{name: "multiple dispatch phases", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}, {PhaseType: fixedPhaseTypeSingle}}, wantError: "requires one single-group phase"},
		{name: "argument without protocol declaration", acceptsDispatch: true, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, wantError: `requires contract="dispatch"`},
		{name: "protocol without argument declaration", contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, wantError: `must declare launch argument "dispatch_contract"`},
		{name: "recorded argument without protocol declaration", acceptsDispatch: true, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, recorded: true},
		{name: "recorded protocol without argument declaration", contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, recorded: true},
		{name: "non-dispatch grouping unchanged", phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeIndividual}}},
		{name: "non-dispatch phases unchanged", phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}, {PhaseType: fixedPhaseTypeSingle}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			if tt.recorded {
				env.OnGetVersion(sharedStoreExecutionChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion).Once()
			}
			launchArgs := map[string]any{}
			if tt.acceptsDispatch {
				launchArgs[sharedresultstore.DispatchContractLaunchArg] = "template"
			}
			m := &Module{
				resolveScreenTestOptionsFn: temporalutil.NewExecuteActivityFunc[resolveScreenTestOptionsArgs, screenTestOptions](
					"screentest", "resolve_screen_test_options", nil, temporalutil.DefaultFastTimeout),
			}
			env.RegisterActivityWithOptions(
				func(context.Context, resolveScreenTestOptionsArgs) (*screenTestOptions, error) {
					return &screenTestOptions{Contract: tt.contract, LaunchArgs: launchArgs, PhaseConfigs: tt.phases}, nil
				},
				activity.RegisterOptions{Name: "screentest/resolve_screen_test_options"},
			)
			var resolved touchless.ResolvedScreenTest
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				resolved, err = (TouchlessSeam{Module: m}).ResolveScreenTest(ctx, "dispatch.star", "dispatch")
				return err
			})
			err := env.GetWorkflowError()
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) || !strings.Contains(err.Error(), "dispatch.star/dispatch") {
					t.Fatalf("resolution error = %v, want incompatible dispatch preset rejected before launch", err)
				}
				if resolved.Handle() != nil {
					t.Error("invalid dispatch preset returned a launchable validator")
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve validator: %v", err)
			}
			validator, ok := resolved.Handle().(*Validator)
			if !ok || !reflect.DeepEqual(validator.phaseConfigs, tt.phases) {
				t.Errorf("resolved validator = %#v, want the original phases", resolved.Handle())
			}
			env.AssertExpectations(t)
		})
	}
}
