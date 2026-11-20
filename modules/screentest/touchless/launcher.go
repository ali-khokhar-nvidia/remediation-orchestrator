// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The launcher wrapper: dispatches one planned test through the screentest
// module's orchestration. Platform-neutral — which scheduler runs underneath
// a test is the screentest module's concern, never this seam's
package touchless

import (
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

// touchlessEngineIdentity attributes the engine's own resets
const touchlessEngineIdentity = "touchless-engine"

const dispatchWorkflowNamingChangeID = "touchless_dispatch_workflow_naming"

// screentestLauncher implements ScreenTestCapability over the screentest module
type screentestLauncher struct {
	screentest screentestModule
	// maxParallel is passed explicitly: the screentest module's unset-config
	// default is sized for interactive use and would silently throttle the pipeline
	maxParallel int
	// resolved holds this tick's tests; the launcher is built per tick, so a
	// replay rebuilds it from the same recorded lookups
	resolved map[testIdentity]ResolvedScreenTest
	// Batches and phases share this tick's launcher, so repeated dispatches
	// cannot reuse identities by restarting a batch-local sequence.
	dispatchLaunchSequence uint64
}

type testIdentity struct {
	scriptName, workflowName string
}

var _ ScreenTestCapability = (*screentestLauncher)(nil)

func newScreentestLauncher(module screentestModule, bindings pipelineBindings) *screentestLauncher {
	return &screentestLauncher{screentest: module, maxParallel: bindings.maxParallelTests, resolved: map[testIdentity]ResolvedScreenTest{}}
}

// ResolveTests looks each test up once per tick; a test two phases share
// resolves at the first
func (l *screentestLauncher) ResolveTests(ctx workflow.Context, phase pipeline.PhaseType, tests []suite) error {
	for _, test := range tests {
		identity := testIdentity{scriptName: test.ScriptName, workflowName: test.WorkflowName}
		resolved, done := l.resolved[identity]
		if !done {
			var err error
			resolved, err = l.screentest.ResolveScreenTest(ctx, test.ScriptName, test.WorkflowName)
			if err != nil {
				return fmt.Errorf("phase %s test %s/%s: %w", phase, test.ScriptName, test.WorkflowName, err)
			}
		}
		if err := validateDispatchContractBinding(phase, test, resolved); err != nil {
			return err
		}
		if !done {
			l.resolved[identity] = resolved
		}
	}
	return nil
}

// validateDispatchContractBinding keeps the suite and validator declarations
// paired. Otherwise a deterministic configuration error would surface only
// after can_launch and repeat on every tick.
func validateDispatchContractBinding(phase pipeline.PhaseType, test suite, resolved ResolvedScreenTest) error {
	hasInvocations := len(test.Invocations) > 0
	declaresContract := resolved.DeclaresLaunchArg(sharedresultstore.DispatchContractLaunchArg)
	if hasInvocations == declaresContract {
		return nil
	}
	if hasInvocations {
		return fmt.Errorf(
			"phase %s suite %q test %s/%s declares invocations, but its validator does not declare launch argument %q",
			phase, test.SuiteName, test.ScriptName, test.WorkflowName, sharedresultstore.DispatchContractLaunchArg,
		)
	}
	return fmt.Errorf(
		"phase %s suite %q test %s/%s uses a validator that declares launch argument %q, but its suite entry declares no invocations",
		phase, test.SuiteName, test.ScriptName, test.WorkflowName, sharedresultstore.DispatchContractLaunchArg,
	)
}

// RegisterPipeline relays to the screentest module's pipeline registry
func (l *screentestLauncher) RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error {
	return l.screentest.RegisterPipeline(ctx, args)
}

// GetOrCreatePipelineRun relays to the screentest module's own upsert
func (l *screentestLauncher) GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.ResolvedScope) (int64, error) {
	return l.screentest.GetOrCreatePipelineRun(ctx, scope.Scope())
}

// Launch dispatches with the plan's launch floor: a gate verdict below it
// is refused whole, naming the blocked nodes, and resolves on a later tick;
// at or above it, the gate's accepted set launches and the outcome names it
func (l *screentestLauncher) Launch(ctx workflow.Context, scope pipeline.ResolvedScope, req LaunchRequest) (*LaunchOutcome, error) {
	if err := validateLaunchRequest(req); err != nil {
		return nil, err
	}
	var launchArgsFor pipeline.LaunchArgsFor
	var phaseName, workflowIDPipelineName string
	if len(req.Invocations) > 0 {
		phaseName = req.SuiteName
		l.dispatchLaunchSequence++
		launchSequence := l.dispatchLaunchSequence
		if workflow.GetVersion(ctx, dispatchWorkflowNamingChangeID, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			workflowIDPipelineName = scope.Scope().EntrypointName
		}
		launchArgsFor = func(launchable []string) (map[string]any, error) {
			return dispatchLaunchArgs(ctx, req, launchable, launchSequence)
		}
	}
	resolved, ok := l.resolved[testIdentity{scriptName: req.TestScriptName, workflowName: req.TestWorkflowName}]
	if !ok {
		return nil, fmt.Errorf("launch of %s/%s for phase %s was never resolved this tick; refusing a producer bug", req.TestScriptName, req.TestWorkflowName, req.Phase)
	}
	hostnames := hostnamesOf(req.Nodes)
	// a replay must see the parallelism the original run dispatched with, not the worker's current config
	var maxParallel int
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return l.maxParallel
	})
	if err := encoded.Get(&maxParallel); err != nil {
		return nil, fmt.Errorf("read launch parallelism for %s/%s: %w", req.TestScriptName, req.TestWorkflowName, err)
	}
	launched, workflowID, launchable, err := l.screentest.LaunchScreenTest(ctx, ScreenTestLaunchArgs{
		ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
			Hostnames: hostnames, Tags: l.runTags(scope, req),
			MaxParallelTests: maxParallel, LaunchArgsFor: launchArgsFor,
			MinLaunchable: req.MinLaunchable, PhaseName: phaseName,
			WorkflowIDPipelineName: workflowIDPipelineName,
		},
		Test: resolved,
	})
	if err != nil {
		return nil, fmt.Errorf("launch %s/%s on %d nodes: %w", req.TestScriptName, req.TestWorkflowName, len(hostnames), err)
	}
	if !launched {
		accepted := make(map[string]bool, len(launchable))
		for _, hostname := range launchable {
			accepted[hostname] = true
		}
		blocked := make([]string, 0)
		for _, hostname := range hostnames {
			if !accepted[hostname] {
				blocked = append(blocked, hostname)
			}
		}
		// the gate is the test's own registered can_launch — this wrapper
		// cannot know its semantics, so it claims no reason code; the text
		// names the blocked nodes and a code-aware layer can say more later
		return &LaunchOutcome{
			IsRefused: true,
			Blocked:   blocked,
			Reason: fmt.Sprintf("%d of %d nodes are not launchable (%s)",
				len(blocked), len(hostnames), strings.Join(blocked, ",")),
		}, nil
	}
	return &LaunchOutcome{WorkflowID: workflowID, Launched: launchable}, nil
}

// validateLaunchRequest catches the producer bugs a real dispatch must never
// reach: an empty cohort, an unnamed test, or a request nobody assigned to a
// phase
func validateLaunchRequest(req LaunchRequest) error {
	if len(req.Nodes) == 0 {
		return fmt.Errorf("launch of %s/%s names no nodes; refusing a producer bug", req.TestScriptName, req.TestWorkflowName)
	}
	if req.TestScriptName == "" || req.TestWorkflowName == "" {
		return fmt.Errorf("launch for phase %s does not name the test to dispatch; refusing a producer bug", req.Phase)
	}
	if req.Phase == "" {
		return fmt.Errorf("launch of %s/%s belongs to no phase; refusing a producer bug", req.TestScriptName, req.TestWorkflowName)
	}
	if len(req.Invocations) > 0 && strings.TrimSpace(req.SuiteName) == "" {
		return fmt.Errorf("dispatch launch of %s/%s names no suite; refusing an unscoped launch", req.TestScriptName, req.TestWorkflowName)
	}
	return nil
}

// ResetPhaseTest stamps the attribution and clock a planner may not read
func (l *screentestLauncher) ResetPhaseTest(ctx workflow.Context, scope pipeline.ResolvedScope, req ResetPhaseTestRequest) error {
	hostnames := make(map[string]string, len(req.Nodes))
	for _, node := range req.Nodes {
		hostnames[node.DatacenterNodeID] = node.Hostname
	}
	tests := make([]pipeline.ResetTest, 0, len(req.Tests))
	for _, test := range req.Tests {
		tests = append(tests, pipeline.ResetTest{ScriptName: test.ScriptName, WorkflowName: test.WorkflowName, SuiteName: test.evidencePhaseName()})
	}
	return l.screentest.ResetPipelineTests(ctx, pipeline.ResetPipelineTestsArgs{
		Scope:                   scope.Scope(),
		Phase:                   req.Phase,
		Tests:                   tests,
		DomainName:              req.DomainName,
		RackName:                req.RackName,
		DatacenterNodeIDs:       idsOf(req.Nodes),
		DatacenterNodeHostnames: hostnames,
		ResetAt:                 workflow.Now(ctx),
		CreatedBy:               touchlessEngineIdentity,
	})
}

// runTags joins the pipeline's identity tag with the plan-stated ones.
// The join happens here, not in the planner: plans must be portable across
// pipelines, so only this wrapper stamps whose launch it is
func (l *screentestLauncher) runTags(scope pipeline.ResolvedScope, req LaunchRequest) []string {
	return append([]string{scope.RunSelectionTag()}, req.RunTags...)
}
