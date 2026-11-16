// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// A serial launch costs a gate activity, a child start and their history
// events per test; a large phase spent most of its tick there. A batch gates
// and starts a whole chunk of tests as independent workflows from one
// activity, so only the requests and their outcomes reach history

const launchScreenTestsActivityName = "launch_screen_tests"

const (
	// launchChunkSize and launchChunkBytes bound one activity call's requests,
	// because both its input and its result land in the caller's history
	launchChunkSize  = 1000
	launchChunkBytes = 256 << 10

	// launchGateTimeout fails a gate that hangs as its own request, so one stuck
	// gate cannot outlast the heartbeat and fail the whole call
	launchGateTimeout = time.Minute
	// launchStartBudget is one start's share of the call deadline; a start is a
	// single frontend request
	launchStartBudget = 30 * time.Second
	// launchHeartbeatTimeout outlives the longest silent step, one gate
	launchHeartbeatTimeout = 2 * launchGateTimeout
	// launchStaggerSlice keeps a long stagger from starving the heartbeat
	launchStaggerSlice = launchGateTimeout / 2
	// launchQueueBudget is how long a call may wait for a worker; the call is
	// attempted once, so this is the only slack beyond its own run time
	launchQueueBudget = 5 * time.Minute
)

// launchScreenTestsRetryPolicy attempts a call once: a retry could start a test
// twice, and a failed request waits for the next tick instead
var launchScreenTestsRetryPolicy = temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1})

// launchScreenTestsTimeout sizes a call for every request taking its whole gate
// and start budget plus a stagger before each gate. The heartbeat, not this
// deadline, is what catches a stuck call
func launchScreenTestsTimeout(requests int, stagger time.Duration) temporalutil.Timeout {
	startToClose := time.Duration(requests) * (launchGateTimeout + launchStartBudget + stagger)
	return temporalutil.Timeout{
		StartToClose:     startToClose,
		ScheduleToClose:  startToClose + launchQueueBudget,
		HeartbeatTimeout: launchHeartbeatTimeout,
	}
}

// LaunchScreenTestResultKind is a batch request's outcome
type LaunchScreenTestResultKind string

const (
	// LaunchScreenTestLaunched started the test on every requested node
	LaunchScreenTestLaunched LaunchScreenTestResultKind = "launched"
	// LaunchScreenTestPartial started the test on the gate's accepted subset,
	// which met the request's floor
	LaunchScreenTestPartial LaunchScreenTestResultKind = "partial"
	// LaunchScreenTestRefused is the gate's verdict below the floor, not an error
	LaunchScreenTestRefused LaunchScreenTestResultKind = "refused"
	// LaunchScreenTestFailed started nothing for this request
	LaunchScreenTestFailed LaunchScreenTestResultKind = "failed"
)

// LaunchScreenTestRequest is one gated launch. It carries identifiers only:
// the test's registered options are loaded on the worker
type LaunchScreenTestRequest struct {
	// Group labels the request in logs
	Group         string
	ScriptName    string
	WorkflowName  string
	Hostnames     []string
	MinLaunchable int
	Tags          []string
	// MaxParallelTests at zero takes the module default
	MaxParallelTests int
	// PhaseName names the run's single phase for dispatch launches
	PhaseName string
	// WorkflowIDPipelineName selects the suite-aware workflow ID format
	WorkflowIDPipelineName string
	Dispatch               *LaunchScreenTestDispatch `json:",omitempty"`
}

// LaunchScreenTestDispatch is what a dispatch launch adds to its request; the
// contract itself is built on the worker from the gate's accepted nodes
type LaunchScreenTestDispatch struct {
	LaunchSequence uint64
	// DatacenterNodeIDs pairs with the request's Hostnames by position
	DatacenterNodeIDs []string
	// InvocationsKey names the call's invocation set, so a suite's invocations
	// cross history once per call rather than once per group
	InvocationsKey string
}

// LaunchScreenTestsCall is one phase's batch of launches
type LaunchScreenTestsCall struct {
	StaggerSeconds int
	// StartedEarlier says a test already started earlier in this phase, so the
	// first request here is paced too
	StartedEarlier bool
	// DispatchSender names who sends this call's dispatch contracts
	DispatchSender string
	// DispatchInvocations holds each invocation set the requests name
	DispatchInvocations map[string][]sharedresultstore.DispatchInvocation
	Requests            []LaunchScreenTestRequest
}

// LaunchScreenTestResult answers one request
type LaunchScreenTestResult struct {
	Kind LaunchScreenTestResultKind
	// Accepted is the gate's answer when it is smaller than the request
	Accepted []string `json:",omitempty"`
	// WorkflowID and RunID are the execution actually started
	WorkflowID string `json:",omitempty"`
	RunID      string `json:",omitempty"`
	Error      string `json:",omitempty"`
}

type (
	launchScreenTestsArgs struct {
		// RunID and SentAt come from the launching workflow so a contract's
		// identities are those of its run, never of the worker that built it
		RunID               string
		SentAt              time.Time
		StaggerSeconds      int
		StartedEarlier      bool
		DispatchSender      string                                            `json:",omitempty"`
		DispatchInvocations map[string][]sharedresultstore.DispatchInvocation `json:",omitempty"`
		Requests            []LaunchScreenTestRequest
	}
	launchScreenTestsResult struct {
		Results []LaunchScreenTestResult
	}
)

// LaunchScreenTests gates and starts a phase's screen tests, one activity call
// per chunk, and answers every request in request order. Each request fails on
// its own; a call that fails whole fails each of its requests. Nothing is
// started when the error is set
func (m *Module) LaunchScreenTests(ctx workflow.Context, call LaunchScreenTestsCall) ([]LaunchScreenTestResult, error) {
	results := make([]LaunchScreenTestResult, len(call.Requests))
	sendable := make([]bool, len(call.Requests))
	for i, req := range call.Requests {
		if req.Dispatch != nil {
			if _, ok := call.DispatchInvocations[req.Dispatch.InvocationsKey]; !ok {
				results[i] = failedLaunch(fmt.Errorf("dispatch launch names invocation set %q the call does not carry; refusing a producer bug", req.Dispatch.InvocationsKey))
				continue
			}
		}
		sendable[i] = true
	}

	chunks, oversized := chunkLaunchRequests(call.Requests, sendable, call.DispatchInvocations, launchChunkSize, launchChunkBytes)
	for _, refused := range oversized {
		results[refused.index] = failedLaunch(refused.err)
	}
	startedEarlier := call.StartedEarlier
	runID := workflow.GetInfo(ctx).WorkflowExecution.RunID
	sentAt := workflow.Now(ctx)
	stagger := time.Duration(call.StaggerSeconds) * time.Second
	for _, chunk := range chunks {
		timeout := launchScreenTestsTimeout(len(chunk.requests), stagger)
		out, err := m.launchScreenTestsFn(ctx, launchScreenTestsArgs{
			RunID:               runID,
			SentAt:              sentAt,
			StaggerSeconds:      call.StaggerSeconds,
			StartedEarlier:      startedEarlier,
			DispatchSender:      call.DispatchSender,
			DispatchInvocations: chunk.invocations,
			Requests:            chunk.requests,
		},
			temporalutil.WithActivityStartToCloseTimeout(timeout.StartToClose),
			temporalutil.WithActivityScheduleToCloseTimeout(timeout.ScheduleToClose),
		).Get(ctx)
		if err == nil && (out == nil || len(out.Results) != len(chunk.requests)) {
			got := 0
			if out != nil {
				got = len(out.Results)
			}
			err = fmt.Errorf("launching %d screen tests returned %d results; refusing a producer bug", len(chunk.requests), got)
		}
		for j, index := range chunk.indexes {
			if err != nil {
				results[index] = failedLaunch(fmt.Errorf("launch call for %d screen tests: %w", len(chunk.requests), err))
				continue
			}
			results[index] = out.Results[j]
			if kind := out.Results[j].Kind; kind == LaunchScreenTestLaunched || kind == LaunchScreenTestPartial {
				startedEarlier = true
			}
		}
	}
	return results, nil
}

// launchIDTakesNodes is the serial path's rule for suffixing the accepted nodes
func launchIDTakesNodes(req LaunchScreenTestRequest) bool {
	return req.WorkflowIDPipelineName == "" && slices.Contains(req.Tags, E2ETouchlessPipelineTag)
}

func failedLaunch(err error) LaunchScreenTestResult {
	return LaunchScreenTestResult{Kind: LaunchScreenTestFailed, Error: err.Error()}
}

type launchRefusal struct {
	index int
	err   error
}

type launchChunk struct {
	indexes     []int
	requests    []LaunchScreenTestRequest
	invocations map[string][]sharedresultstore.DispatchInvocation
}

// chunkLaunchRequests packs the sendable requests in order into chunks of at
// most limit requests and about budget encoded bytes, measured the way the
// recorder measures its writes. An invocation set counts once per chunk that
// names it. A request that alone exceeds the budget is refused on its own
func chunkLaunchRequests(requests []LaunchScreenTestRequest, sendable []bool, invocations map[string][]sharedresultstore.DispatchInvocation, limit, budget int) ([]launchChunk, []launchRefusal) {
	var chunks []launchChunk
	var oversized []launchRefusal
	var current launchChunk
	currentBytes := 0
	closeChunk := func() {
		if len(current.requests) > 0 {
			chunks = append(chunks, current)
		}
		current, currentBytes = launchChunk{}, 0
	}
	for i, req := range requests {
		if !sendable[i] {
			continue
		}
		size, err := encodedLaunchSize(req)
		if err != nil {
			oversized = append(oversized, launchRefusal{i, err})
			continue
		}
		key, keySize := "", 0
		if req.Dispatch != nil {
			key = req.Dispatch.InvocationsKey
			if keySize, err = encodedLaunchSize(map[string][]sharedresultstore.DispatchInvocation{key: invocations[key]}); err != nil {
				oversized = append(oversized, launchRefusal{i, err})
				continue
			}
		}
		if size+keySize > budget {
			oversized = append(oversized, launchRefusal{i, fmt.Errorf("launch request for %s/%s (group %s) encodes to %d bytes, over the %d-byte call budget; refusing to send an oversized payload",
				req.ScriptName, req.WorkflowName, req.Group, size+keySize, budget)})
			continue
		}
		cost := func() int {
			if _, carried := current.invocations[key]; carried || req.Dispatch == nil {
				return size
			}
			return size + keySize
		}
		if len(current.requests) == limit || currentBytes+cost() > budget {
			closeChunk()
		}
		currentBytes += cost()
		if req.Dispatch != nil {
			if current.invocations == nil {
				current.invocations = map[string][]sharedresultstore.DispatchInvocation{}
			}
			current.invocations[key] = invocations[key]
		}
		current.indexes = append(current.indexes, i)
		current.requests = append(current.requests, req)
	}
	closeChunk()
	return chunks, oversized
}

func encodedLaunchSize(value any) (int, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return 0, fmt.Errorf("measure launch payload: %w", err)
	}
	return len(encoded), nil
}

func (sta *screentestActivities) launchScreenTests(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
	m := sta.module
	launcher := &screenTestBatchLauncher{
		loadTest: func(ctx context.Context, scriptName, entrypointName string) (*launchableScreenTest, error) {
			entrypoint, err := m.getRegisteredEntrypoint(ctx, &EntrypointInfoArgs{scriptName: scriptName, entrypointName: entrypointName})
			if err != nil {
				return nil, fmt.Errorf("validation workflow not found: %s: %w", entrypointName, err)
			}
			options, err := screenTestOptionsOf(entrypoint)
			if err != nil {
				return nil, fmt.Errorf("failed to read screen test options: %w", err)
			}
			return &launchableScreenTest{gate: func(ctx context.Context, hostnames []string) ([]string, error) {
				logger := log.With(activity.GetLogger(ctx), "script_name", scriptName, "entrypoint_name", entrypointName)
				return sta.runCanLaunchFn(ctx, logger, entrypoint, hostnames)
			}, options: options}, nil
		},
		executor:                m.tenantWorkflowExecutor,
		temporalClient:          func(ctx context.Context) client.Client { return activity.GetClient(ctx) },
		taskQueue:               m.Worker.TaskQueue(),
		defaultMaxParallelTests: func() int { return m.config.MaxParallelTests },
		gateTimeout:             launchGateTimeout,
		sleep:                   sleepContext,
		now:                     time.Now,
	}
	return launcher.run(ctx, args)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// launchableScreenTest is one registered test loaded on the worker
type launchableScreenTest struct {
	gate    func(ctx context.Context, hostnames []string) ([]string, error)
	options *screenTestOptions
}

type screenTestBatchLauncher struct {
	loadTest                func(ctx context.Context, scriptName, entrypointName string) (*launchableScreenTest, error)
	executor                *workflowexec.TenantExecutor
	temporalClient          func(context.Context) client.Client
	taskQueue               string
	defaultMaxParallelTests func() int
	gateTimeout             time.Duration
	sleep                   func(context.Context, time.Duration) error
	now                     func() time.Time
}

type loadedScreenTest struct {
	test *launchableScreenTest
	err  error
}

func (l *screenTestBatchLauncher) run(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
	stagger := time.Duration(args.StaggerSeconds) * time.Second
	started := args.StartedEarlier
	loaded := map[[2]string]loadedScreenTest{}
	results := make([]LaunchScreenTestResult, 0, len(args.Requests))
	for i, req := range args.Requests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result, err := l.launch(ctx, args, req, loaded, started, stagger)
		if err != nil {
			return nil, err
		}
		if result.Kind == LaunchScreenTestLaunched || result.Kind == LaunchScreenTestPartial {
			started = true
		}
		results = append(results, result)
		activity.RecordHeartbeat(ctx, i+1)
	}
	return &launchScreenTestsResult{Results: results}, nil
}

// launch answers one request; its error is reserved for the call's context
// ending, which fails the whole call
func (l *screenTestBatchLauncher) launch(ctx context.Context, args launchScreenTestsArgs, req LaunchScreenTestRequest,
	loaded map[[2]string]loadedScreenTest, started bool, stagger time.Duration,
) (LaunchScreenTestResult, error) {
	test := req.ScriptName + "/" + req.WorkflowName
	fail := func(format string, a ...any) (LaunchScreenTestResult, error) {
		return failedLaunch(fmt.Errorf("launch %s for group %s: %w", test, req.Group, fmt.Errorf(format, a...))), nil
	}
	if req.ScriptName == "" || req.WorkflowName == "" {
		return fail("script_name and workflow_name are required")
	}
	if len(req.Tags) == 0 {
		return fail("at least one tag must be specified before launching a screen test")
	}
	if err := validateLaunchShape(req.Tags, len(req.Hostnames), req.MinLaunchable); err != nil {
		return fail("%w", err)
	}
	if req.Dispatch != nil && len(req.Dispatch.DatacenterNodeIDs) != len(req.Hostnames) {
		return fail("dispatch names %d node IDs for %d hostnames; refusing a producer bug", len(req.Dispatch.DatacenterNodeIDs), len(req.Hostnames))
	}

	entrypointName := createEntrypointName(req.WorkflowName)
	key := [2]string{req.ScriptName, entrypointName}
	entry, ok := loaded[key]
	if !ok {
		entry.test, entry.err = l.loadTest(ctx, req.ScriptName, entrypointName)
		loaded[key] = entry
	}
	if entry.err != nil {
		return fail("%w", entry.err)
	}

	// pacing comes before the gate so the start acts on a verdict no older
	// than the gate itself; whatever the verdict, the wait was owed
	if started && stagger > 0 {
		if err := l.pace(ctx, stagger); err != nil {
			return LaunchScreenTestResult{}, err
		}
	}
	activity.RecordHeartbeat(ctx, "gating "+test)
	accepted, err := l.gate(ctx, entry.test, req.Hostnames)
	if ctx.Err() != nil {
		return LaunchScreenTestResult{}, ctx.Err()
	}
	if err != nil {
		return fail("execute can-launch gate: %w", err)
	}
	activity.RecordHeartbeat(ctx, "gated "+test)
	// the result reports only a smaller answer, which is lossless only while
	// the answer is drawn from the request
	if err = withinRequest(req.Hostnames, accepted); err != nil {
		return fail("can_launch answer: %w", err)
	}
	var subset []string
	if len(accepted) < len(req.Hostnames) {
		subset = accepted
	}
	if len(accepted) < req.MinLaunchable {
		activity.GetLogger(ctx).Info("screen test launch refused by the can_launch gate",
			"test", test, "group", req.Group, "min_launchable", req.MinLaunchable,
			"requested", len(req.Hostnames), "launchable", accepted)
		return LaunchScreenTestResult{Kind: LaunchScreenTestRefused, Accepted: subset}, nil
	}

	var overrides map[string]any
	if req.Dispatch != nil {
		var contract string
		if contract, err = dispatchContract(args, req, accepted); err != nil {
			return fail("build launch arguments: %w", err)
		}
		overrides = map[string]any{sharedresultstore.DispatchContractLaunchArg: contract}
	}
	launchArgs, err := mergeLaunchArgs(entry.test.options.LaunchArgs, overrides)
	if err != nil {
		return fail("%w", err)
	}
	phaseConfigs := make([]FixedPhaseConfig, 0, len(entry.test.options.PhaseConfigs))
	for _, phaseConfig := range entry.test.options.PhaseConfigs {
		phaseConfigs = append(phaseConfigs, *phaseConfig)
	}
	if req.PhaseName != "" {
		// the suite names the run's phase without renaming the shared preset
		if len(phaseConfigs) != 1 {
			return fail("phase name %q needs one registered phase, found %d", req.PhaseName, len(phaseConfigs))
		}
		phaseConfigs[0].PhaseName = req.PhaseName
	}
	options := ScreenTestOptions{
		ScriptName:        req.ScriptName,
		EntrypointName:    entrypointName,
		NodeSelection:     &NodeSelectionConfig{ExplicitNodes: accepted},
		MaxParallelTests:  req.MaxParallelTests,
		FixedPhaseConfigs: phaseConfigs,
		LaunchArgs:        launchArgs,
		Tags:              req.Tags,
		NodeLockMode:      entry.test.options.NodeLockMode,
	}
	if err = completeScreenTestOptions(&options, l.defaultMaxParallelTests); err != nil {
		return fail("%w", err)
	}
	workflowID, err := l.workflowID(ctx, req, entrypointName, accepted)
	if err != nil {
		return fail("resolve workflow ID: %w", err)
	}
	run, err := l.executor.Execute(ctx, l.temporalClient(ctx), workflowexec.TenantStartRequest{
		ID: workflowexec.LogicalID(workflowID),
		Options: client.StartWorkflowOptions{
			TaskQueue: l.taskQueue,
			Memo: map[string]any{
				MemoKeyScriptName:     options.ScriptName,
				MemoKeyEntrypointName: options.EntrypointName,
			},
			// the SDK otherwise answers a running duplicate with that run, which
			// would report someone else's execution as this launch
			WorkflowExecutionErrorWhenAlreadyStarted: true,
		},
	}, ScreenTestOrchestrationWorkflowName, options)
	if err != nil {
		return fail("start on %d launchable nodes: %w", len(accepted), err)
	}
	kind := LaunchScreenTestLaunched
	if subset != nil {
		kind = LaunchScreenTestPartial
	}
	return LaunchScreenTestResult{Kind: kind, Accepted: subset, WorkflowID: run.GetID(), RunID: run.GetRunID()}, nil
}

// dispatchContract targets the gate's accepted nodes, which withinRequest has
// already held to the request, by both names the request planned for them
func dispatchContract(args launchScreenTestsArgs, req LaunchScreenTestRequest, accepted []string) (string, error) {
	nodeIDs := make(map[string]string, len(req.Hostnames))
	for i, hostname := range req.Hostnames {
		nodeIDs[hostname] = req.Dispatch.DatacenterNodeIDs[i]
	}
	nodes := make([]sharedresultstore.DispatchNode, len(accepted))
	for i, hostname := range accepted {
		nodes[i] = sharedresultstore.DispatchNode{Hostname: hostname, DatacenterNodeID: nodeIDs[hostname]}
	}
	return sharedresultstore.BuildDispatchContract(sharedresultstore.DispatchContractInput{
		RunID:          args.RunID,
		LaunchSequence: req.Dispatch.LaunchSequence,
		SentAt:         args.SentAt,
		SuiteName:      req.PhaseName,
		Sender:         args.DispatchSender,
		Nodes:          nodes,
		Invocations:    args.DispatchInvocations[req.Dispatch.InvocationsKey],
	})
}

// workflowID names a start the way the serial path does: tenant scope before
// the clamp, so the clamp's hash covers the prefix. The name carries only a
// second. Every request after a phase's first start waits out its stagger,
// which the spec holds to at least a second, between the previous start and
// this clock read; that wait is what keeps two starts of one test apart. A
// collision still fails at start
func (l *screenTestBatchLauncher) workflowID(ctx context.Context, req LaunchScreenTestRequest, entrypointName string, accepted []string) (string, error) {
	naming := screenTestWorkflowNaming{PipelineName: req.WorkflowIDPipelineName, PhaseName: req.PhaseName}
	logical := generateScreenTestWorkflowIDWithTimestamp(naming, req.ScriptName, entrypointName, func() int64 { return l.now().Unix() })
	workflowID, err := l.executor.ResolveID(ctx, workflowexec.LogicalID(logical))
	if err != nil {
		return "", err
	}
	if req.WorkflowIDPipelineName != "" {
		workflowID = ClampWorkflowID(workflowID)
	}
	if launchIDTakesNodes(req) {
		workflowID = ClampWorkflowID(workflowIDWithSlurmNodes(workflowID, accepted))
	}
	return workflowID, nil
}

func withinRequest(requested, accepted []string) error {
	unanswered := make(map[string]bool, len(requested))
	for _, hostname := range requested {
		unanswered[hostname] = true
	}
	for _, hostname := range accepted {
		if !unanswered[hostname] {
			return fmt.Errorf("names hostname %q twice or without it being requested", hostname)
		}
		unanswered[hostname] = false
	}
	return nil
}

// gate runs the test's can_launch under the serial path's deadline; the
// starlark call cannot be interrupted, so a late answer is abandoned
func (l *screenTestBatchLauncher) gate(ctx context.Context, test *launchableScreenTest, hostnames []string) ([]string, error) {
	type verdict struct {
		hostnames []string
		err       error
	}
	answered := make(chan verdict, 1)
	go func() {
		accepted, err := test.gate(ctx, hostnames)
		answered <- verdict{accepted, err}
	}()
	timer := time.NewTimer(l.gateTimeout)
	defer timer.Stop()
	select {
	case v := <-answered:
		return v.hostnames, v.err
	case <-timer.C:
		return nil, fmt.Errorf("can_launch did not answer within %s", l.gateTimeout)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *screenTestBatchLauncher) pace(ctx context.Context, stagger time.Duration) error {
	for stagger > 0 {
		step := min(stagger, launchStaggerSlice)
		if err := l.sleep(ctx, step); err != nil {
			return fmt.Errorf("stagger before a launch: %w", err)
		}
		activity.RecordHeartbeat(ctx, "pacing")
		stagger -= step
	}
	return nil
}
