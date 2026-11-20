// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// stubScreentestWorkflowOps captures wfOps calls and returns canned values so
// the workflow's script-dispatch + result-query path can be exercised without
// a real script-workflow runtime. Each test sets the queryResult / queryErr /
// dispatchErr / scriptErr fields to drive a specific scenario. scriptErr is
// returned by the stubChildWorkflowFuture's Get to simulate a script workflow
// that errored before producing a result.
type stubScreentestWorkflowOps struct {
	dispatchedReq core.WorkflowExecutionRequest
	dispatchErr   error
	scriptErr     error
	queryCalls    int
	queryResult   any
	queryErr      error
}

// stubChildWorkflowFuture is the minimal workflow.ChildWorkflowFuture impl
// that satisfies the workflow body's await on ExecuteChildWorkflow's result.
// The workflow only calls Get; the other interface methods exist to satisfy
// the type contract and panic loudly if a future revision starts using them.
type stubChildWorkflowFuture struct {
	getErr error
}

func (f *stubChildWorkflowFuture) Get(_ workflow.Context, _ any) error { return f.getErr }
func (f *stubChildWorkflowFuture) IsReady() bool                       { return true }
func (f *stubChildWorkflowFuture) GetChildWorkflowExecution() workflow.Future {
	panic("stubChildWorkflowFuture.GetChildWorkflowExecution not implemented")
}

func (f *stubChildWorkflowFuture) SignalChildWorkflow(_ workflow.Context, _ string, _ any) workflow.Future {
	panic("stubChildWorkflowFuture.SignalChildWorkflow not implemented")
}

func (s *stubScreentestWorkflowOps) GetLatestScript(workflow.Context, string) (*scriptrt.Script, error) {
	return nil, errors.New("GetLatestScript not used in this test")
}

func (s *stubScreentestWorkflowOps) GetWorkflowArgs(context.Context, string, string, any) error {
	return errors.New("GetWorkflowArgs not used in this test")
}

func (s *stubScreentestWorkflowOps) ExecuteChildWorkflow(_ workflow.Context, req core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error) {
	s.dispatchedReq = req
	if s.dispatchErr != nil {
		return nil, s.dispatchErr
	}
	return &core.ChildWorkflowResult{
		WorkflowID: "agent-classification-test-wf-id",
		RunID:      "agent-classification-test-run-id",
		Future:     &stubChildWorkflowFuture{getErr: s.scriptErr},
	}, nil
}

func (s *stubScreentestWorkflowOps) QueryWorkflowResult(_ workflow.Context, _, _, _, _ string, _ bool) (any, error) {
	s.queryCalls++
	return s.queryResult, s.queryErr
}

func (s *stubScreentestWorkflowOps) HasEntrypoint(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error) {
	return false, errors.New("HasEntrypoint not used in this test")
}

func (s *stubScreentestWorkflowOps) GetEntrypoints(workflow.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return nil, errors.New("GetEntrypoints not used in this test")
}

func (s *stubScreentestWorkflowOps) GetEntrypoint(workflow.Context, scriptrt.EntrypointType, string, string) (*scriptrt.Entrypoint, error) {
	return nil, errors.New("GetEntrypoint not used in this test")
}

func (s *stubScreentestWorkflowOps) ExecuteFn(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
	return nil, errors.New("ExecuteFn not used in this test")
}

func (s *stubScreentestWorkflowOps) GetEntrypointsByScriptID(workflow.Context, uuid.UUID, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error) {
	return nil, errors.New("GetEntrypointsByScriptID not used in this test")
}

// stubAgentClassificationActivities captures activity inputs and returns canned results.
// Each per-test instance can be inspected after env.ExecuteWorkflow returns
// to assert that the workflow drove the right (state, category) write.
type stubAgentClassificationActivities struct {
	// Activities from concurrent child workflows share the call records.
	mu sync.Mutex

	lockAcquired  bool
	lockRecovered bool
	lockErr       error
	lockCalls     []acquireAgentLockArgs

	failureDetails *getFailureDetailsResult
	failureErr     error

	writeCalls []WriteAgentClassificationArgs
	writeErr   error

	metricsCalls []WriteAgentClassificationMetricsArgs
	metricsErr   error

	// shadow + fan-out test fields.
	shadowWriteCalls []writeShadowClassificationArgs
	shadowWriteErr   error

	unmatchedIDs []int64
	matchedIDs   []int64
	byStateErr   error

	markCalls []markUnprocessedFailureTerminalArgs
	markErr   error

	summaryTokens int64
	sumErr        error

	canonicalCategory string
	canonicalErr      error
}

func (s *stubAgentClassificationActivities) acquireAgentLock(_ context.Context, args acquireAgentLockArgs) (*acquireAgentLockResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lockCalls = append(s.lockCalls, args)
	if args.FailureID <= 0 {
		return nil, temporal.NewNonRetryableApplicationError("invalid failure_id", "InvalidArgument", nil)
	}
	if s.lockErr != nil {
		return nil, s.lockErr
	}
	return &acquireAgentLockResult{Acquired: s.lockAcquired, Recovered: s.lockRecovered}, nil
}

func (s *stubAgentClassificationActivities) getFailureDetails(_ context.Context, args getFailureDetailsArgs) (*getFailureDetailsResult, error) {
	if args.FailureID <= 0 {
		return nil, temporal.NewNonRetryableApplicationError("invalid failure_id", "InvalidArgument", nil)
	}
	if s.failureErr != nil {
		return nil, s.failureErr
	}
	return s.failureDetails, nil
}

func (s *stubAgentClassificationActivities) writeAgentClassification(_ context.Context, args WriteAgentClassificationArgs) (*writeAgentClassificationResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeCalls = append(s.writeCalls, args)
	if s.writeErr != nil {
		return nil, s.writeErr
	}
	return &writeAgentClassificationResult{}, nil
}

func (s *stubAgentClassificationActivities) writeAgentClassificationMetrics(_ context.Context, args WriteAgentClassificationMetricsArgs) (*writeAgentClassificationMetricsResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metricsCalls = append(s.metricsCalls, args)
	if s.metricsErr != nil {
		return nil, s.metricsErr
	}
	return &writeAgentClassificationMetricsResult{}, nil
}

func (s *stubAgentClassificationActivities) writeShadowClassification(_ context.Context, args writeShadowClassificationArgs) (*writeShadowClassificationResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shadowWriteCalls = append(s.shadowWriteCalls, args)
	if s.shadowWriteErr != nil {
		return nil, s.shadowWriteErr
	}
	return &writeShadowClassificationResult{}, nil
}

func (s *stubAgentClassificationActivities) getFailuresByState(_ context.Context, args getFailuresByStateArgs) (*getFailuresByStateResult, error) {
	if s.byStateErr != nil {
		return nil, s.byStateErr
	}
	switch args.State {
	case results.ClassificationStateRegexUnmatched:
		return &getFailuresByStateResult{FailureIDs: s.unmatchedIDs}, nil
	case results.ClassificationStateRegexMatched:
		return &getFailuresByStateResult{FailureIDs: s.matchedIDs}, nil
	default:
		return &getFailuresByStateResult{}, nil
	}
}

func (s *stubAgentClassificationActivities) markUnprocessedFailureTerminal(_ context.Context, args markUnprocessedFailureTerminalArgs) (*markUnprocessedFailureTerminalResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markCalls = append(s.markCalls, args)
	if s.markErr != nil {
		return nil, s.markErr
	}
	return &markUnprocessedFailureTerminalResult{}, nil
}

func (s *stubAgentClassificationActivities) sumAgentClassificationTokens(_ context.Context, _ sumAgentClassificationTokensArgs) (*sumAgentClassificationTokensResult, error) {
	if s.sumErr != nil {
		return nil, s.sumErr
	}
	return &sumAgentClassificationTokensResult{Total: s.summaryTokens}, nil
}

func (s *stubAgentClassificationActivities) getCanonicalCategory(_ context.Context, _ getCanonicalCategoryArgs) (*getCanonicalCategoryResult, error) {
	if s.canonicalErr != nil {
		return nil, s.canonicalErr
	}
	return &getCanonicalCategoryResult{Category: s.canonicalCategory}, nil
}

// setupAgentClassificationTestEnv builds a TestWorkflowEnvironment with stub activities
// and a stub wfOps wired into a partially-initialized *Module. The stubs
// can be inspected after env.ExecuteWorkflow returns to verify the workflow
// drove the right downstream calls.
func setupAgentClassificationTestEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, *Module, *stubAgentClassificationActivities, *stubScreentestWorkflowOps) {
	t.Helper()
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	mockW := worker.NewMockWorker()

	testStep := "sw_sys_mem_ecc"
	stubActs := &stubAgentClassificationActivities{
		lockAcquired: true,
		failureDetails: &getFailureDetailsResult{
			FailureID: 42, TestName: "multinccl", Hostname: "node-A",
			SummaryID: 7, CreatedAt: time.Now(),
			ErrorMessage: "NCCL AllReduce timeout on rank 3",
			TestStep:     &testStep,
		},
	}
	stubOps := &stubScreentestWorkflowOps{}

	metrics, err := InitScreenTestMetrics("test-datacenter")
	if err != nil {
		t.Fatalf("InitScreenTestMetrics: %v", err)
	}

	m := &Module{
		Worker:  mockW,
		wfOps:   stubOps,
		metrics: metrics,
	}

	m.acquireAgentLockFn = temporalutil.RegisterActivity(
		mockW, "screentest", "acquire_agent_lock",
		stubActs.acquireAgentLock, temporalutil.DefaultFastTimeout,
	)
	m.getFailureDetailsFn = temporalutil.RegisterActivity(
		mockW, "screentest", "get_failure_details",
		stubActs.getFailureDetails, temporalutil.DefaultFastTimeout,
	)
	m.writeAgentClassificationFn = temporalutil.RegisterActivity(
		mockW, "screentest", "write_agent_classification",
		stubActs.writeAgentClassification, temporalutil.DefaultFastTimeout,
	)
	m.writeAgentClassificationMetricsFn = temporalutil.RegisterActivity(
		mockW, "screentest", "write_agent_classification_metrics",
		stubActs.writeAgentClassificationMetrics, temporalutil.DefaultFastTimeout,
	)
	m.writeShadowClassificationFn = temporalutil.RegisterActivity(
		mockW, "screentest", "write_shadow_classification",
		stubActs.writeShadowClassification, temporalutil.DefaultFastTimeout,
	)

	env.RegisterActivityWithOptions(stubActs.acquireAgentLock, activity.RegisterOptions{Name: "screentest/acquire_agent_lock"})
	env.RegisterActivityWithOptions(stubActs.getFailureDetails, activity.RegisterOptions{Name: "screentest/get_failure_details"})
	env.RegisterActivityWithOptions(stubActs.writeAgentClassification, activity.RegisterOptions{Name: "screentest/write_agent_classification"})
	env.RegisterActivityWithOptions(stubActs.writeAgentClassificationMetrics, activity.RegisterOptions{Name: "screentest/write_agent_classification_metrics"})
	env.RegisterActivityWithOptions(stubActs.writeShadowClassification, activity.RegisterOptions{Name: "screentest/write_shadow_classification"})
	env.RegisterWorkflowWithOptions(m.RunAgentClassificationWorkflow, workflow.RegisterOptions{Name: AgentClassificationWorkflowName})

	return env, m, stubActs, stubOps
}

func runAgentClassificationWorkflow(t *testing.T, env *testsuite.TestWorkflowEnvironment, args RunAgentClassificationWorkflowArgs) (*RunAgentClassificationWorkflowResult, error) {
	t.Helper()
	env.ExecuteWorkflow(AgentClassificationWorkflowName, args)
	if !env.IsWorkflowCompleted() {
		return nil, fmt.Errorf("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var res RunAgentClassificationWorkflowResult
	if gerr := env.GetWorkflowResult(&res); gerr != nil {
		return nil, gerr
	}
	return &res, nil
}

func TestRunAgentClassificationWorkflow(t *testing.T) {
	t.Run("happy path classified GPU", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU",
			"description":            "thermal pattern",
			"iterations_to_choice":   int64(3),
			"max_iterations_reached": false,
			"tokens_input":           int64(8400),
			"tokens_output":          int64(420),
			"model":                  "gpt-4o",
			"effort_level":           "high",
			"agent_label":            "screentest-classification",
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_classified" {
			t.Errorf("state: got %q, want agent_classified", res.State)
		}
		if res.Category != "gpu" {
			t.Errorf("category: got %q, want gpu", res.Category)
		}
		if res.IterationsToChoice != 3 {
			t.Errorf("iterations: got %d, want 3", res.IterationsToChoice)
		}

		if len(stubActs.writeCalls) != 1 {
			t.Fatalf("write calls: got %d, want 1", len(stubActs.writeCalls))
		}
		wc := stubActs.writeCalls[0]
		if wc.State != "agent_classified" || wc.Category != "gpu" {
			t.Errorf("write call: got (state=%q category=%q), want (agent_classified, gpu)", wc.State, wc.Category)
		}

		if len(stubActs.metricsCalls) != 1 {
			t.Fatalf("metrics calls: got %d, want 1", len(stubActs.metricsCalls))
		}
		// Regression guard: a workflow-body change that drops the new fields
		// from WriteAgentClassificationMetricsArgs would silently zero the
		// per-summary cost rollup feeding the fan-out budget cap.
		mc := stubActs.metricsCalls[0]
		if mc.TokensInput != 8400 || mc.TokensOutput != 420 {
			t.Errorf("metrics tokens: got (input=%d output=%d), want (8400, 420)", mc.TokensInput, mc.TokensOutput)
		}
		if mc.ModelName != "gpt-4o" {
			t.Errorf("metrics ModelName: got %q, want gpt-4o", mc.ModelName)
		}
		if mc.EffortLevel != "high" {
			t.Errorf("metrics EffortLevel: got %q, want high", mc.EffortLevel)
		}
		if mc.AgentLabel != "screentest-classification" {
			t.Errorf("metrics AgentLabel: got %q, want screentest-classification", mc.AgentLabel)
		}

		// Guards against a workflow-body refactor dropping RunID from
		// the activity args; same-RunID reclaim depends on it.
		if len(stubActs.lockCalls) != 1 {
			t.Fatalf("lock calls: got %d, want 1", len(stubActs.lockCalls))
		}
		if stubActs.lockCalls[0].RunID == "" {
			t.Errorf("lock call RunID: got empty, want non-empty")
		}
	})

	t.Run("happy path classified NETWORK", func(t *testing.T) {
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "NETWORK",
			"description":            "NCCL collective failure",
			"iterations_to_choice":   int64(2),
			"max_iterations_reached": false,
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_classified" || res.Category != "network" {
			t.Errorf("got (state=%q category=%q), want (agent_classified, network)", res.State, res.Category)
		}
	})

	t.Run("recovered claim proceeds past the recovery branch and reaches terminal write", func(t *testing.T) {
		// Stub signals lockRecovered=true to drive the workflow body's
		// recovery branch (metric + structured log fire). The workflow
		// must NOT short-circuit; it must proceed to dispatch the script
		// and reach the terminal write.
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubActs.lockRecovered = true
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU",
			"description":            "post-recovery classification",
			"iterations_to_choice":   int64(1),
			"max_iterations_reached": false,
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error after recovery: %v", err)
		}
		if res.State != "agent_classified" || res.Category != "gpu" {
			t.Errorf("workflow result after recovery: got (state=%q category=%q), want (agent_classified, gpu)", res.State, res.Category)
		}
		if len(stubActs.writeCalls) != 1 {
			t.Errorf("write calls after recovery: got %d, want 1 (workflow must continue past recovery branch)", len(stubActs.writeCalls))
		}
	})

	t.Run("unclassifiable on UNKNOWN choice", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "UNKNOWN",
			"description":            "no signal",
			"iterations_to_choice":   int64(1),
			"max_iterations_reached": false,
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "unclassifiable" || res.Category != "" {
			t.Errorf("got (state=%q category=%q), want (unclassifiable, \"\")", res.State, res.Category)
		}
		if len(stubActs.writeCalls) == 0 {
			t.Fatalf("no writeAgentClassification call recorded")
		}
		if stubActs.writeCalls[0].Category != "" {
			t.Errorf("write call category: got %q, want empty (no parent update on unclassifiable)", stubActs.writeCalls[0].Category)
		}
	})

	t.Run("agent_errored when script child workflow itself errors", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.scriptErr = errors.New("child workflow timeout")

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_errored" {
			t.Errorf("state: got %q, want agent_errored (script child errored)", res.State)
		}
		if len(stubActs.writeCalls) == 0 || stubActs.writeCalls[0].State != "agent_errored" {
			t.Errorf("expected agent_errored write, got %v", stubActs.writeCalls)
		}
		if stubOps.queryCalls != 0 {
			t.Errorf("query calls when script errored: got %d, want 0 (skip query on script error)", stubOps.queryCalls)
		}
		if res.Error == "" {
			t.Errorf("Result.Error: got empty, want non-empty (Go-side script error should be propagated for fan-out bucketing)")
		}
	})

	t.Run("agent_capped when max_iterations_reached", func(t *testing.T) {
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU", // would be classified but capping overrides
			"description":            "ran out of iterations",
			"iterations_to_choice":   int64(20),
			"max_iterations_reached": true,
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_capped" {
			t.Errorf("state: got %q, want agent_capped", res.State)
		}
		if !res.MaxIterationsReached {
			t.Errorf("max_iterations_reached: got false, want true")
		}
	})

	t.Run("agent_errored when script returns ERROR sentinel", func(t *testing.T) {
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "ERROR",
			"description":            "agent.execute returned binding error",
			"iterations_to_choice":   int64(0),
			"max_iterations_reached": false,
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_errored" {
			t.Errorf("state: got %q, want agent_errored", res.State)
		}
		if res.Error != "" {
			t.Errorf("Result.Error: got %q, want empty (script-side ERROR sentinel is not a Go error)", res.Error)
		}
	})

	t.Run("agent_errored when script dispatch fails", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.dispatchErr = errors.New("script not loaded")

		_, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err == nil {
			t.Fatalf("expected workflow error on dispatch failure, got nil")
		}
		// Even on dispatch failure, the workflow should write agent_errored
		// so the row does not get stranded in agent_running.
		if len(stubActs.writeCalls) == 0 {
			t.Fatalf("expected agent_errored recovery write, got no writes")
		}
		if stubActs.writeCalls[0].State != "agent_errored" {
			t.Errorf("expected agent_errored write on dispatch failure, got state=%q", stubActs.writeCalls[0].State)
		}
	})

	t.Run("agent_errored when decoder fails", func(t *testing.T) {
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		// Missing 'choice' field triggers decoder error.
		stubOps.queryResult = map[string]any{"description": "no choice field"}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_errored" {
			t.Errorf("state: got %q, want agent_errored (decoder failure)", res.State)
		}
		if res.Error == "" {
			t.Errorf("Result.Error: got empty, want non-empty (decoder failure is a Go-side error)")
		}
	})

	t.Run("already_claimed short-circuit when claim returns false", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubActs.lockAcquired = false

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "already_claimed" {
			t.Errorf("state: got %q, want already_claimed", res.State)
		}
		if stubOps.queryCalls != 0 {
			t.Errorf("query calls on already_claimed: got %d, want 0", stubOps.queryCalls)
		}
		if len(stubActs.writeCalls) != 0 {
			t.Errorf("write calls on already_claimed: got %d, want 0", len(stubActs.writeCalls))
		}
	})

	t.Run("invalid failure id rejected at workflow boundary", func(t *testing.T) {
		env, _, _, _ := setupAgentClassificationTestEnv(t)
		_, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 0})
		if err == nil {
			t.Fatalf("expected workflow error on invalid failure_id, got nil")
		}
	})

	t.Run("mode shadow plumbed through dispatched args", func(t *testing.T) {
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU",
			"description":            "thermal",
			"iterations_to_choice":   int64(1),
			"max_iterations_reached": false,
		}

		_, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42, Mode: AgentClassificationModeShadow})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		gotMode, _ := stubOps.dispatchedReq.Args["mode"].(AgentClassificationMode)
		if gotMode != AgentClassificationModeShadow {
			t.Errorf("dispatched mode: got %q, want %q", gotMode, AgentClassificationModeShadow)
		}
	})

	t.Run("mode defaults to production when empty", func(t *testing.T) {
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU",
			"description":            "thermal",
			"iterations_to_choice":   int64(1),
			"max_iterations_reached": false,
		}

		_, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		gotMode, _ := stubOps.dispatchedReq.Args["mode"].(AgentClassificationMode)
		if gotMode != AgentClassificationModeProduction {
			t.Errorf("dispatched mode: got %q, want %q", gotMode, AgentClassificationModeProduction)
		}
	})

	t.Run("failure details pre-loaded into dispatched args", func(t *testing.T) {
		// Dropping error_message or test_step from the dispatch args silently
		// reintroduces the extra agent iteration this change removed.
		env, _, _, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "NETWORK",
			"description":            "x",
			"iterations_to_choice":   int64(1),
			"max_iterations_reached": false,
		}

		if _, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42}); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if got, _ := stubOps.dispatchedReq.Args["error_message"].(string); got != "NCCL AllReduce timeout on rank 3" {
			t.Errorf("dispatched error_message: got %q, want the loaded message", got)
		}
		if got, _ := stubOps.dispatchedReq.Args["test_step"].(string); got != "sw_sys_mem_ecc" {
			t.Errorf("dispatched test_step: got %q, want sw_sys_mem_ecc", got)
		}
		// The entrypoint binds these 7 keys by name; a dropped/renamed key
		// breaks dispatch.
		if n := len(stubOps.dispatchedReq.Args); n != 7 {
			t.Errorf("dispatched args count: got %d, want 7 (failure_id, test_name, test_step, error_message, hostname, lookback_days, mode)", n)
		}
	})

	t.Run("nil test_step collapses to empty string in dispatched args", func(t *testing.T) {
		// Guards the nil *string collapse — a bare *string in the Args map
		// panics scriptrt's conversion.
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubActs.failureDetails.TestStep = nil
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU",
			"description":            "x",
			"iterations_to_choice":   int64(1),
			"max_iterations_reached": false,
		}

		if _, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{FailureID: 42}); err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		got, ok := stubOps.dispatchedReq.Args["test_step"].(string)
		if !ok || got != "" {
			t.Errorf("dispatched test_step for nil: got %v (ok=%v), want empty string", got, ok)
		}
	})
}

func TestDecodeAgentScriptResult(t *testing.T) {
	tests := []struct {
		name    string
		input   any
		want    scriptResult
		wantErr bool
	}{
		{
			name: "well-formed dict",
			input: map[string]any{
				"choice":                 "GPU",
				"description":            "thermal",
				"iterations_to_choice":   int64(3),
				"max_iterations_reached": false,
			},
			want: scriptResult{Choice: "GPU", Description: "thermal", IterationsToChoice: 3, MaxIterationsReached: false},
		},
		{
			name:    "missing choice field",
			input:   map[string]any{"description": "no choice"},
			wantErr: true,
		},
		{
			name:    "wrong type at top level",
			input:   []any{"not", "a", "map"},
			wantErr: true,
		},
		{
			name:    "choice field present but wrong type",
			input:   map[string]any{"choice": int64(7), "description": "x"},
			wantErr: true,
		},
		{
			name:    "choice field present but empty string",
			input:   map[string]any{"choice": "", "description": "x"},
			wantErr: true,
		},
		{
			name: "iterations as float64 (JSON path)",
			input: map[string]any{
				"choice":                 "NETWORK",
				"description":            "x",
				"iterations_to_choice":   float64(5),
				"max_iterations_reached": false,
			},
			want: scriptResult{Choice: "NETWORK", Description: "x", IterationsToChoice: 5, MaxIterationsReached: false},
		},
		{
			name: "capped result",
			input: map[string]any{
				"choice":                 "GPU",
				"description":            "out of iterations",
				"iterations_to_choice":   int64(20),
				"max_iterations_reached": true,
			},
			want: scriptResult{Choice: "GPU", Description: "out of iterations", IterationsToChoice: 20, MaxIterationsReached: true},
		},
		{
			// json-tag mapping guard: a field rename or tag rename on either
			// AgentWorkflowResults or scriptResult would silently drop into
			// zero-value without a decoder change.
			name: "tokens and agent metadata present",
			input: map[string]any{
				"choice":                 "MEMORY",
				"description":            "ECC bursts",
				"iterations_to_choice":   int64(4),
				"max_iterations_reached": false,
				"tokens_input":           int64(1234),
				"tokens_output":          int64(567),
				"model":                  "gpt-4o",
				"effort_level":           "high",
				"agent_label":            "screentest-classification",
			},
			want: scriptResult{
				Choice: "MEMORY", Description: "ECC bursts",
				IterationsToChoice: 4, MaxIterationsReached: false,
				TokensInput: 1234, TokensOutput: 567,
				Model: "gpt-4o", EffortLevel: "high", AgentLabel: "screentest-classification",
			},
		},
		{
			// Backward-compat: input that omits the new fields decodes
			// cleanly to zero/empty values per the json:",omitempty" tags.
			name: "no tokens or metadata — decodes to zero values",
			input: map[string]any{
				"choice":                 "SOFTWARE",
				"description":            "panic in driver",
				"iterations_to_choice":   int64(2),
				"max_iterations_reached": false,
			},
			want: scriptResult{Choice: "SOFTWARE", Description: "panic in driver", IterationsToChoice: 2, MaxIterationsReached: false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeAgentScriptResult(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Errorf("expected error, got nil with result %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("decode: got %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Lowercase wantCategory is deliberate. Recorded Temporal histories pin the
// workflow-side mapping to lowercase. The store uppercases on write.
func TestClassifyAgentOutcome(t *testing.T) {
	tests := []struct {
		name         string
		scriptErr    error
		res          scriptResult
		wantState    string
		wantCategory string
	}{
		{name: "script error wins all", scriptErr: errors.New("dispatch failed"), res: scriptResult{Choice: "GPU"}, wantState: "agent_errored"},
		{name: "ERROR sentinel", res: scriptResult{Choice: "ERROR"}, wantState: "agent_errored"},
		{name: "capped overrides choice", res: scriptResult{Choice: "GPU", MaxIterationsReached: true}, wantState: "agent_capped"},
		{name: "UNKNOWN", res: scriptResult{Choice: "UNKNOWN"}, wantState: "unclassifiable"},
		{name: "GPU classified", res: scriptResult{Choice: "GPU"}, wantState: "agent_classified", wantCategory: "gpu"},
		{name: "NETWORK classified", res: scriptResult{Choice: "NETWORK"}, wantState: "agent_classified", wantCategory: "network"},
		{name: "HEALTH classified", res: scriptResult{Choice: "HEALTH"}, wantState: "agent_classified", wantCategory: "health"},
		{name: "INFRASTRUCTURE classified", res: scriptResult{Choice: "INFRASTRUCTURE"}, wantState: "agent_classified", wantCategory: "infrastructure"},
		{name: "SOFTWARE classified", res: scriptResult{Choice: "SOFTWARE"}, wantState: "agent_classified", wantCategory: "software"},
		{name: "MEMORY classified", res: scriptResult{Choice: "MEMORY"}, wantState: "agent_classified", wantCategory: "memory"},
		// Defense-in-depth: an off-set choice (would indicate script-side
		// drift or runtime leakage past agent.execute()'s choices kwarg)
		// routes to agent_errored, not silently to a bogus category.
		{name: "off-set choice routes to agent_errored", res: scriptResult{Choice: "FOOBAR"}, wantState: "agent_errored"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, category := classifyAgentOutcome(tt.scriptErr, tt.res)
			if state != tt.wantState || category != tt.wantCategory {
				t.Errorf("got (%q, %q), want (%q, %q)", state, category, tt.wantState, tt.wantCategory)
			}
		})
	}
}

func TestRunAgentClassificationWorkflow_ShadowMode(t *testing.T) {
	t.Run("shadow classified GPU: no lock, no primary write, shadow category written", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "GPU",
			"description":            "thermal pattern",
			"iterations_to_choice":   int64(2),
			"max_iterations_reached": false,
			"tokens_input":           int64(5000),
			"tokens_output":          int64(300),
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{
			FailureID: 42,
			Mode:      AgentClassificationModeShadow,
		})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "agent_classified" || res.Category != "gpu" {
			t.Errorf("got (state=%q category=%q), want (agent_classified, gpu)", res.State, res.Category)
		}
		// Shadow takes no lock and never writes the live classification.
		if len(stubActs.lockCalls) != 0 {
			t.Errorf("lock calls in shadow mode: got %d, want 0", len(stubActs.lockCalls))
		}
		if len(stubActs.writeCalls) != 0 {
			t.Errorf("primary write calls in shadow mode: got %d, want 0", len(stubActs.writeCalls))
		}
		if len(stubActs.shadowWriteCalls) != 1 {
			t.Fatalf("shadow write calls: got %d, want 1", len(stubActs.shadowWriteCalls))
		}
		if sc := stubActs.shadowWriteCalls[0]; sc.FailureID != 42 || sc.Category != "gpu" {
			t.Errorf("shadow write: got (id=%d cat=%q), want (42, gpu)", sc.FailureID, sc.Category)
		}
		// Cost is recorded so the fan-out budget sees shadow spend.
		if len(stubActs.metricsCalls) != 1 {
			t.Errorf("metrics calls in shadow mode: got %d, want 1", len(stubActs.metricsCalls))
		}
	})

	t.Run("shadow UNKNOWN: no shadow write (no category to compare)", func(t *testing.T) {
		env, _, stubActs, stubOps := setupAgentClassificationTestEnv(t)
		stubOps.queryResult = map[string]any{
			"choice":                 "UNKNOWN",
			"iterations_to_choice":   int64(4),
			"max_iterations_reached": false,
		}

		res, err := runAgentClassificationWorkflow(t, env, RunAgentClassificationWorkflowArgs{
			FailureID: 42,
			Mode:      AgentClassificationModeShadow,
		})
		if err != nil {
			t.Fatalf("workflow error: %v", err)
		}
		if res.State != "unclassifiable" {
			t.Errorf("state: got %q, want unclassifiable", res.State)
		}
		if len(stubActs.shadowWriteCalls) != 0 {
			t.Errorf("shadow write calls for UNKNOWN: got %d, want 0", len(stubActs.shadowWriteCalls))
		}
	})
}
