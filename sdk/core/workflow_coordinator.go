// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	CoordinatorWorkflowName      = "workflow-coordinator"
	coordinatorAckSignalName     = "coordinator-ack"
	CoordinatorProceedSignalName = "coordinator-proceed"

	scriptserverGetLatestScriptActivity          = "scriptserver/get-latest-script"
	scriptserverResolveDependencyScriptsActivity = "scriptserver/resolve_dependency_scripts"
)

// CoordinatorWorkflowArgs holds inputs to CoordinatorWorkflow. Temporal applies them on the first start only; later joins hit the same run but do not change these fields.
type CoordinatorWorkflowArgs struct {
	ExpectedAcks int

	// AckTimeout bounds the total wait for ACKs. Zero means wait forever; positive means proceed with whoever acked by the deadline.
	AckTimeout time.Duration

	// Starlark function CoordinatorFunctionName in CoordinatorScriptName; runs only on the coordinator workflow.
	CoordinatorScriptName   string
	CoordinatorFunctionName string

	// ConfigRef pins callback modules to the config selected by the first member.
	ConfigRef tenant.ConfigRef
}

// CoordinatorAckSignal is the payload for coordinator-ack signals.
type CoordinatorAckSignal struct {
	MemberKey        string
	MemberWorkflowID string
	MemberRunID      string
}

// CoordinatorProceedSignal is the payload sent to each member when the coordinator signals proceed.
type CoordinatorProceedSignal struct {
	AckedCount int
	TimedOut   bool
}

type addMemberToCoordinatorArgs struct {
	CoordinatorWorkflowID   string
	ExpectedAcks            int
	AckTimeout              time.Duration
	CoordinatorScriptName   string
	CoordinatorFunctionName string
	TaskQueue               string
	CoordinatorAckSignal
}

type addMemberToCoordinatorResult struct{}

// Joins this member to the shared coordinator (same workflow id); first call starts it, later calls signal only; coordinator counts members then signals proceed.
func (a *activities) addMemberToCoordinator(ctx context.Context, args addMemberToCoordinatorArgs) (*addMemberToCoordinatorResult, error) {
	c := activity.GetClient(ctx)
	opts := client.StartWorkflowOptions{
		TaskQueue:                args.TaskQueue,
		WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}
	ack := CoordinatorAckSignal{
		MemberKey:        args.MemberKey,
		MemberWorkflowID: args.MemberWorkflowID,
		MemberRunID:      args.MemberRunID,
	}
	wfArgs := CoordinatorWorkflowArgs{
		ExpectedAcks:            args.ExpectedAcks,
		AckTimeout:              args.AckTimeout,
		CoordinatorScriptName:   args.CoordinatorScriptName,
		CoordinatorFunctionName: args.CoordinatorFunctionName,
		ConfigRef:               tenantcontext.ConfigRefFromActivityContext(ctx),
	}
	_, err := a.maestro.TenantWorkflowExecutor.SignalWithStart(ctx, c, workflowexec.TenantStartRequest{
		ID:      workflowexec.LogicalID(args.CoordinatorWorkflowID),
		Options: opts,
	}, coordinatorAckSignalName, ack,
		CoordinatorWorkflowName, wfArgs)
	if err != nil {
		return nil, err
	}
	return &addMemberToCoordinatorResult{}, nil
}

// GetCoordinatorWorkflowDefinition loads callbacks with the workflow's tenant
// runtime. A nil resolver uses the process runtime for static deployments.
func (m *Maestro) GetCoordinatorWorkflowDefinition(resolveRuntime func(workflow.Context, tenant.ConfigRef) (workflow.Context, *scriptrt.Runtime, error)) func(ctx workflow.Context, args CoordinatorWorkflowArgs) error {
	return func(ctx workflow.Context, args CoordinatorWorkflowArgs) error {
		rt := m.Runtime
		if args.CoordinatorFunctionName != "" && resolveRuntime != nil {
			// Older histories loaded callbacks without fetching tenant configuration.
			if workflow.GetVersion(ctx, "coordinator-dynamic-module-loading", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
				ctx = tenantcontext.WithConfigRef(ctx, args.ConfigRef)
				var err error
				ctx, rt, err = resolveRuntime(ctx, args.ConfigRef)
				if err != nil {
					return fmt.Errorf("resolve coordinator runtime: %w", err)
				}
			}
		}
		return workflowCoordinatorWorkflowImpl(ctx, rt, args)
	}
}

type scriptserverGetLatestScriptActivityArgs struct {
	Name string
}

type scriptserverGetLatestScriptActivityResult struct {
	Script *scriptrt.Script
}

type scriptserverResolveDependencyScriptsActivityArgs struct {
	RootScriptID uuid.UUID
}

type scriptserverResolveDependencyScriptsActivityResult struct {
	DependencyScripts map[string]*scriptrt.Script
}

// Runs Starlark with one dict: phase, coordinator_workflow_id, expected_acks, plus any optional keys from extra for this step.
func coordinatorEmitStarlark(ctx workflow.Context, s *scriptrt.Session, fn *starlark.Function, wid string, expectedAcks int, phase string, extra map[string]any) error {
	if fn == nil {
		return nil
	}
	ev := map[string]any{
		"phase":                   phase,
		"coordinator_workflow_id": wid,
		"expected_acks":           expectedAcks,
	}
	maps.Copy(ev, extra)
	return coordinatorRunStarlark(ctx, s, fn, ev)
}

func coordinatorLoadStarlarkSession(ctx workflow.Context, rt *scriptrt.Runtime, scriptName, functionName string) (*scriptrt.Session, *starlark.Function, error) {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: 30 * time.Minute,
	})
	var got scriptserverGetLatestScriptActivityResult
	if err := workflow.ExecuteActivity(actx, scriptserverGetLatestScriptActivity, scriptserverGetLatestScriptActivityArgs{Name: scriptName}).Get(actx, &got); err != nil {
		return nil, nil, fmt.Errorf("get coordinator script %q: %w", scriptName, err)
	}
	if got.Script == nil {
		return nil, nil, fmt.Errorf("coordinator script %q not found", scriptName)
	}
	var deps scriptserverResolveDependencyScriptsActivityResult
	if err := workflow.ExecuteActivity(actx, scriptserverResolveDependencyScriptsActivity, scriptserverResolveDependencyScriptsActivityArgs{RootScriptID: got.Script.ID}).Get(actx, &deps); err != nil {
		return nil, nil, fmt.Errorf("resolve coordinator script dependencies: %w", err)
	}
	s, err := rt.LoadScript(got.Script,
		scriptrt.WithWorkflowContext(ctx),
		scriptrt.WithDependencyScripts(deps.DependencyScripts),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("load coordinator script: %w", err)
	}
	fnVal, err := s.GetGlobal(functionName)
	if err != nil {
		return nil, nil, err
	}
	if fnVal == nil {
		return nil, nil, fmt.Errorf("coordinator function %q not found in script %q", functionName, scriptName)
	}
	fn, ok := fnVal.(*starlark.Function)
	if !ok {
		return nil, nil, fmt.Errorf("coordinator function %q is not a function", functionName)
	}
	return s, fn, nil
}

func coordinatorRunStarlark(ctx workflow.Context, s *scriptrt.Session, fn *starlark.Function, event map[string]any) error {
	fnArgs, err := scriptrt.NewArgsFromMap(s.Runtime(), fn, map[string]any{"event": event})
	if err != nil {
		return fmt.Errorf("coordinator Starlark args: %w", err)
	}
	_, err = s.Execute(ctx, fn, fnArgs)
	if err != nil {
		return fmt.Errorf("coordinator Starlark %q: %w", fn.Name(), err)
	}
	return nil
}

func workflowCoordinatorWorkflowImpl(ctx workflow.Context, rt *scriptrt.Runtime, args CoordinatorWorkflowArgs) error {
	if args.ExpectedAcks <= 0 {
		return fmt.Errorf("expected_acks must be positive")
	}
	if args.CoordinatorFunctionName != "" && args.CoordinatorScriptName == "" {
		return fmt.Errorf("coordinator_script_name is required when coordinator_function_name is set")
	}
	if args.CoordinatorFunctionName != "" && rt == nil {
		return fmt.Errorf("coordinator Starlark requires a non-nil Runtime on Maestro")
	}

	wid := workflow.GetInfo(ctx).WorkflowExecution.ID

	var coordSession *scriptrt.Session
	var coordFn *starlark.Function
	if args.CoordinatorFunctionName != "" {
		var err error
		coordSession, coordFn, err = coordinatorLoadStarlarkSession(ctx, rt, args.CoordinatorScriptName, args.CoordinatorFunctionName)
		if err != nil {
			return err
		}
		if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "started", nil); err != nil {
			return err
		}
	}

	var ackTimer workflow.Future
	if args.AckTimeout > 0 {
		ackTimer = workflow.NewTimer(ctx, args.AckTimeout)
	}
	timedOut := false
	ch := workflow.GetSignalChannel(ctx, coordinatorAckSignalName)
	seen := make(map[string]struct{}, args.ExpectedAcks)
	var ordered []CoordinatorAckSignal
	for !timedOut && len(seen) < args.ExpectedAcks {
		var sig CoordinatorAckSignal
		if ackTimer == nil {
			ch.Receive(ctx, &sig)
		} else {
			sel := workflow.NewSelector(ctx)
			sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &sig) })
			sel.AddFuture(ackTimer, func(workflow.Future) { timedOut = true })
			sel.Select(ctx)
			if timedOut {
				break
			}
		}
		if sig.MemberKey == "" {
			if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "ignored_empty_ack", map[string]any{
				"joined":    len(seen),
				"remaining": args.ExpectedAcks - len(seen),
			}); err != nil {
				return err
			}
			continue
		}
		if _, ok := seen[sig.MemberKey]; ok {
			if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "ignored_duplicate_ack", map[string]any{
				"member_key": sig.MemberKey,
				"joined":     len(seen),
				"remaining":  args.ExpectedAcks - len(seen),
			}); err != nil {
				return err
			}
			continue
		}
		seen[sig.MemberKey] = struct{}{}
		ordered = append(ordered, sig)
		joined := len(seen)
		remaining := args.ExpectedAcks - joined
		if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "member_joined", map[string]any{
			"member_key":         sig.MemberKey,
			"member_workflow_id": sig.MemberWorkflowID,
			"member_run_id":      sig.MemberRunID,
			"joined":             joined,
			"remaining":          remaining,
		}); err != nil {
			return err
		}
	}

	membersOrdered := make([]string, len(ordered))
	for i, ackSig := range ordered {
		membersOrdered[i] = ackSig.MemberKey
	}
	if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "quorum_reached", map[string]any{
		"joined":          len(ordered),
		"remaining":       0,
		"members_ordered": membersOrdered,
	}); err != nil {
		return err
	}

	proceedPayload := CoordinatorProceedSignal{AckedCount: len(ordered), TimedOut: timedOut}
	var errs []error
	for _, p := range ordered {
		if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "sending_proceed", map[string]any{
			"member_key":         p.MemberKey,
			"member_workflow_id": p.MemberWorkflowID,
			"member_run_id":      p.MemberRunID,
			"members_ordered":    membersOrdered,
		}); err != nil {
			errs = append(errs, err)
		}
		if err := workflow.SignalExternalWorkflow(ctx, p.MemberWorkflowID, p.MemberRunID, CoordinatorProceedSignalName, proceedPayload).Get(ctx, nil); err != nil {
			errs = append(errs, fmt.Errorf("signal member %s: %w", p.MemberKey, err))
		}
	}

	if err := coordinatorEmitStarlark(ctx, coordSession, coordFn, wid, args.ExpectedAcks, "completed", map[string]any{
		"members_ordered": membersOrdered,
	}); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// Signal-starts (or signals) the coordinator, then blocks until proceed.
// ackTimeout (if >0) is forwarded to the coordinator's first start and bounds its wait for ACKs.
// proceedTimeout (if >0) bounds this member's wait for the proceed signal; on timeout the caller proceeds without it.
func (m *Maestro) JoinCoordinator(ctx workflow.Context, coordinatorWorkflowID string, expectedAcks int, memberKey, coordinatorScriptName, coordinatorFunctionName string, ackTimeout, proceedTimeout time.Duration) (*CoordinatorProceedSignal, error) {
	if expectedAcks <= 0 {
		return nil, fmt.Errorf("expected_acks must be positive")
	}
	if memberKey == "" {
		return nil, fmt.Errorf("member_key is required")
	}
	if coordinatorFunctionName != "" && coordinatorScriptName == "" {
		return nil, fmt.Errorf("coordinator_script_name is required when coordinator_function_name is set")
	}
	info := workflow.GetInfo(ctx)
	_, err := m.addMemberToCoordinatorFn(ctx, addMemberToCoordinatorArgs{
		CoordinatorWorkflowID:   coordinatorWorkflowID,
		ExpectedAcks:            expectedAcks,
		AckTimeout:              ackTimeout,
		CoordinatorScriptName:   coordinatorScriptName,
		CoordinatorFunctionName: coordinatorFunctionName,
		TaskQueue:               info.TaskQueueName,
		CoordinatorAckSignal: CoordinatorAckSignal{
			MemberKey:        memberKey,
			MemberWorkflowID: info.WorkflowExecution.ID,
			MemberRunID:      info.WorkflowExecution.RunID,
		},
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("add member to coordinator: %w", err)
	}
	var result CoordinatorProceedSignal
	ch := workflow.GetSignalChannel(ctx, CoordinatorProceedSignalName)
	if proceedTimeout <= 0 {
		ch.Receive(ctx, &result)
		return &result, nil
	}
	received := false
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &result); received = true })
	sel.AddFuture(workflow.NewTimer(ctx, proceedTimeout), func(workflow.Future) {})
	sel.Select(ctx)
	if !received {
		return &CoordinatorProceedSignal{TimedOut: true}, nil
	}
	return &result, nil
}
