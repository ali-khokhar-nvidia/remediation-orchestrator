// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"testing"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results/parser"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// stubSummaryStore embeds ResultsStoreProvider so only GetSummariesForWorkflow
// needs an implementation; the embedded nil interface panics if any other method
// is called, which would flag an unexpected dependency.
type stubSummaryStore struct {
	ResultsStoreProvider
	pages [][]*results.ScreentestRunSummary
	err   error
}

func (s *stubSummaryStore) GetSummariesForWorkflow(_ context.Context, _ string, page, _ int) ([]*results.ScreentestRunSummary, int, error) {
	if s.err != nil {
		return nil, 0, s.err
	}
	if page-1 < len(s.pages) {
		return s.pages[page-1], 0, nil
	}
	return nil, 0, nil
}

// pageRecordingStore records the page numbers requested so pagination can be asserted.
type pageRecordingStore struct {
	stubSummaryStore
	seen *[]int
}

func (s *pageRecordingStore) GetSummariesForWorkflow(ctx context.Context, wf string, page, perPage int) ([]*results.ScreentestRunSummary, int, error) {
	*s.seen = append(*s.seen, page)
	return s.stubSummaryStore.GetSummariesForWorkflow(ctx, wf, page, perPage)
}

func summaryPage(ids ...int64) []*results.ScreentestRunSummary {
	out := make([]*results.ScreentestRunSummary, 0, len(ids))
	for _, id := range ids {
		out = append(out, &results.ScreentestRunSummary{ID: id})
	}
	return out
}

func passedSummary(id int64) *results.ScreentestRunSummary {
	return &results.ScreentestRunSummary{
		ID:            id,
		ParsedSummary: parser.ParsedSummary{OverallPassed: true},
	}
}

// TestDispatchRunAnalysis_emptyWorkflowID pins the validation arm: an empty
// orchestration workflow id must be NonRetryable so Temporal doesn't retry a
// permanently-invalid input forever.
func TestDispatchRunAnalysis_emptyWorkflowID(t *testing.T) {
	sta := &screentestActivities{}
	_, err := sta.dispatchRunAnalysis(context.Background(), dispatchRunAnalysisArgs{})
	if err == nil {
		t.Fatal("expected error for empty orchestration workflow id")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("expected *temporal.ApplicationError, got %T: %v", err, err)
	}
	if !appErr.NonRetryable() {
		t.Error("validation error must be non-retryable")
	}
	if appErr.Type() != "InvalidArgument" {
		t.Errorf("error type: got %q, want InvalidArgument", appErr.Type())
	}
}

// A tenant runtime builds the module against a worker with no queue, so the
// dispatch must start on the activity's own queue, never the module worker's.
func TestDispatchRunAnalysis_startsOnTheActivityQueue(t *testing.T) {
	var gotOpts []client.StartWorkflowOptions
	mc := &mockTemporalClient{
		Client: mocks.NewClient(t),
		ExecuteWorkflowFunc: func(_ context.Context, opts client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
			gotOpts = append(gotOpts, opts)
			return nil, nil
		},
	}
	sta := &screentestActivities{module: &Module{
		Worker:                 worker.NewMockWorker(),
		resultsStore:           &stubSummaryStore{pages: [][]*results.ScreentestRunSummary{summaryPage(11)}},
		tenantWorkflowExecutor: singleTenantWorkflowExecutor(),
	}}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.SetWorkerOptions(sdkworker.Options{Interceptors: []interceptor.WorkerInterceptor{temporaltest.ActivityClient(mc)}})
	env.RegisterActivityWithOptions(sta.dispatchRunAnalysis, activity.RegisterOptions{Name: "dispatch_run_analysis"})

	if _, err := env.ExecuteActivity("dispatch_run_analysis", dispatchRunAnalysisArgs{OrchestrationWorkflowID: "orch"}); err != nil {
		t.Fatalf("dispatch_run_analysis: %v", err)
	}
	if len(gotOpts) != 1 {
		t.Fatalf("starts: got %d, want 1", len(gotOpts))
	}
	if gotOpts[0].TaskQueue != "default-test-taskqueue" {
		t.Fatalf("start task queue = %q, want the activity queue %q", gotOpts[0].TaskQueue, "default-test-taskqueue")
	}
}

// TestDispatchRunAnalysisAndLog_errorIsolation: a dispatch activity failure must not
// fail run completion (the orchestrator calls this helper after the run is already
// recorded complete).
func TestDispatchRunAnalysisAndLog_errorIsolation(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	mockW := worker.NewMockWorker()

	failing := func(context.Context, dispatchRunAnalysisArgs) (*dispatchRunAnalysisResult, error) {
		return nil, temporal.NewNonRetryableApplicationError("temporal unavailable", "Unavailable", nil)
	}
	m := &Module{Worker: mockW}
	m.dispatchRunAnalysisFn = temporalutil.RegisterActivity(mockW, "screentest", "dispatch_run_analysis", failing, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(failing, activity.RegisterOptions{Name: "screentest/dispatch_run_analysis"})

	wrapper := func(ctx workflow.Context) error {
		m.dispatchRunAnalysisAndLog(ctx, "orch-wf", "run-1")
		return nil
	}
	env.RegisterWorkflow(wrapper)

	env.ExecuteWorkflow(wrapper)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("dispatch failure must not fail run completion, got: %v", err)
	}
}

func TestDispatchRunAnalysisForRun(t *testing.T) {
	ctx := context.Background()

	t.Run("one analysis workflow per summary with stable id and failed-only reuse", func(t *testing.T) {
		var gotOpts []client.StartWorkflowOptions
		var gotArgs []ScreenTestRunAnalysisArgs
		mc := &mockTemporalClient{
			Client: mocks.NewClient(t),
			ExecuteWorkflowFunc: func(_ context.Context, opts client.StartWorkflowOptions, _ interface{}, a ...interface{}) (client.WorkflowRun, error) {
				gotOpts = append(gotOpts, opts)
				gotArgs = append(gotArgs, a[0].(ScreenTestRunAnalysisArgs))
				return nil, nil
			},
		}
		store := &stubSummaryStore{pages: [][]*results.ScreentestRunSummary{summaryPage(11, 22)}}

		res, err := dispatchRunAnalysisForNonPassingSummaries(ctx, mc, store, nil, "tq", "orch-wf-1", singleTenantWorkflowExecutor())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Dispatched != 2 || res.AlreadyRunning != 0 {
			t.Fatalf("got %+v, want Dispatched=2 AlreadyRunning=0", res)
		}
		if len(gotOpts) != 2 {
			t.Fatalf("ExecuteWorkflow calls: got %d, want 2", len(gotOpts))
		}
		if gotOpts[0].ID != "prism-run-analysis-11" || gotOpts[1].ID != "prism-run-analysis-22" {
			t.Errorf("workflow ids: got %q, %q", gotOpts[0].ID, gotOpts[1].ID)
		}
		if gotOpts[0].WorkflowIDReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY {
			t.Errorf("reuse policy: got %v, want ALLOW_DUPLICATE_FAILED_ONLY", gotOpts[0].WorkflowIDReusePolicy)
		}
		if gotArgs[0].SummaryID != 11 || gotArgs[1].SummaryID != 22 {
			t.Errorf("summary args: got %d, %d", gotArgs[0].SummaryID, gotArgs[1].SummaryID)
		}
	})

	t.Run("passing summaries are skipped, failing ones dispatched", func(t *testing.T) {
		var gotArgs []ScreenTestRunAnalysisArgs
		mc := &mockTemporalClient{
			Client: mocks.NewClient(t),
			ExecuteWorkflowFunc: func(_ context.Context, _ client.StartWorkflowOptions, _ interface{}, a ...interface{}) (client.WorkflowRun, error) {
				gotArgs = append(gotArgs, a[0].(ScreenTestRunAnalysisArgs))
				return nil, nil
			},
		}
		store := &stubSummaryStore{pages: [][]*results.ScreentestRunSummary{{
			passedSummary(11),
			summaryPage(22)[0],
			passedSummary(33),
		}}}

		res, err := dispatchRunAnalysisForNonPassingSummaries(ctx, mc, store, nil, "tq", "orch-wf-1", singleTenantWorkflowExecutor())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Dispatched != 1 || res.SkippedPassing != 2 {
			t.Fatalf("got %+v, want Dispatched=1 SkippedPassing=2", res)
		}
		if len(gotArgs) != 1 || gotArgs[0].SummaryID != 22 {
			t.Fatalf("dispatched args: got %+v, want only summary 22", gotArgs)
		}
	})

	t.Run("already-started is swallowed, not an error", func(t *testing.T) {
		mc := &mockTemporalClient{
			Client: mocks.NewClient(t),
			ExecuteWorkflowFunc: func(context.Context, client.StartWorkflowOptions, interface{}, ...interface{}) (client.WorkflowRun, error) {
				return nil, serviceerror.NewWorkflowExecutionAlreadyStarted("already started", "", "")
			},
		}
		store := &stubSummaryStore{pages: [][]*results.ScreentestRunSummary{summaryPage(7)}}

		res, err := dispatchRunAnalysisForNonPassingSummaries(ctx, mc, store, nil, "tq", "orch", singleTenantWorkflowExecutor())
		if err != nil {
			t.Fatalf("AlreadyStarted must be swallowed, got error: %v", err)
		}
		if res.AlreadyRunning != 1 || res.Dispatched != 0 {
			t.Fatalf("got %+v, want AlreadyRunning=1 Dispatched=0", res)
		}
	})

	t.Run("other dispatch errors surface", func(t *testing.T) {
		mc := &mockTemporalClient{
			Client: mocks.NewClient(t),
			ExecuteWorkflowFunc: func(context.Context, client.StartWorkflowOptions, interface{}, ...interface{}) (client.WorkflowRun, error) {
				return nil, fmt.Errorf("temporal unavailable")
			},
		}
		store := &stubSummaryStore{pages: [][]*results.ScreentestRunSummary{summaryPage(1)}}

		if _, err := dispatchRunAnalysisForNonPassingSummaries(ctx, mc, store, nil, "tq", "orch", singleTenantWorkflowExecutor()); err == nil {
			t.Fatal("expected dispatch error to surface, got nil")
		}
	})

	t.Run("paginates until a short page", func(t *testing.T) {
		var gotPages []int
		full := make([]int64, runAnalysisSummariesPerPage)
		for i := range full {
			full[i] = int64(i + 1)
		}
		mc := &mockTemporalClient{
			Client: mocks.NewClient(t),
			ExecuteWorkflowFunc: func(context.Context, client.StartWorkflowOptions, interface{}, ...interface{}) (client.WorkflowRun, error) {
				return nil, nil
			},
		}
		store := &pageRecordingStore{stubSummaryStore: stubSummaryStore{pages: [][]*results.ScreentestRunSummary{summaryPage(full...), summaryPage(9001, 9002)}}, seen: &gotPages}

		res, err := dispatchRunAnalysisForNonPassingSummaries(ctx, mc, store, nil, "tq", "orch", singleTenantWorkflowExecutor())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Dispatched != runAnalysisSummariesPerPage+2 {
			t.Fatalf("Dispatched: got %d, want %d", res.Dispatched, runAnalysisSummariesPerPage+2)
		}
		if len(gotPages) != 2 || gotPages[0] != 1 || gotPages[1] != 2 {
			t.Fatalf("pages requested: got %v, want [1 2]", gotPages)
		}
	})

	t.Run("no summaries dispatches nothing", func(t *testing.T) {
		var called int
		mc := &mockTemporalClient{
			Client: mocks.NewClient(t),
			ExecuteWorkflowFunc: func(context.Context, client.StartWorkflowOptions, interface{}, ...interface{}) (client.WorkflowRun, error) {
				called++
				return nil, nil
			},
		}
		res, err := dispatchRunAnalysisForNonPassingSummaries(ctx, mc, &stubSummaryStore{}, nil, "tq", "orch", singleTenantWorkflowExecutor())
		if err != nil || res.Dispatched != 0 || called != 0 {
			t.Fatalf("empty run: got res=%+v called=%d err=%v", res, called, err)
		}
	})
}
