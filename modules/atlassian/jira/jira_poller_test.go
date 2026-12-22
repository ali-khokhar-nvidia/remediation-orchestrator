// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker/workertest"
)

func TestJiraPollerBatches(t *testing.T) {
	for _, count := range []int{0, 1, 50, 51, 123} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			w := workertest.NewRecordingWorker()
			ss := signalstore.New(&signalstore.ModuleConfig{}, w, nil, nil, "")
			m := &Module{}
			m.registerWorkItemCaseJQLPoller(w, ss, 5*time.Minute)
			reg := m.caseJQLPollerReg
			if reg.WorkflowName != "jira/workitem.case_jql_poller" || reg.ScheduleID != "schedule_jira/workitem.case_jql_poller" || reg.PollingInterval != 5*time.Minute {
				t.Fatalf("changed poller registration: %+v", reg)
			}
			rows := make([]signalstore.Signal, count)
			for i := range rows {
				rows[i] = signalstore.Signal{
					ID: uuid.New(), WorkflowID: fmt.Sprintf("waiter-%d", i), RunID: fmt.Sprintf("run-%d", i),
					Metadata: map[string]any{"connection_name": "example", "work_item_key": fmt.Sprintf("TEST-%d", i), "work_item_id": strconv.Itoa(i), "jql": "status = Done"},
				}
				env.OnSignalExternalWorkflow("default-test-namespace", rows[i].WorkflowID, rows[i].RunID, rows[i].ID.String(), "status = Done").Return(nil).Once()
			}
			env.RegisterActivityWithOptions(func(_ context.Context, args map[string]any) (any, error) {
				kinds := args["Kinds"].([]any)
				if len(kinds) != 2 || kinds[0] != "jira/workitem.case_jql" || kinds[1] != "workitem.case_jql" {
					return nil, fmt.Errorf("unexpected query kinds: %v", kinds)
				}
				return struct{ Signals []signalstore.Signal }{rows}, nil
			}, activity.RegisterOptions{Name: "signalstore/query_signals"})
			marked := 0
			env.RegisterActivityWithOptions(func(context.Context, signalstore.MarkSignalArgs) (*signalstore.MarkSignalResult, error) {
				marked++
				return &signalstore.MarkSignalResult{}, nil
			}, activity.RegisterOptions{Name: "signalstore/mark_signal"})
			visited := 0
			var sizes []int
			env.RegisterActivityWithOptions(func(_ context.Context, args workItemCaseJQLMatchArgs) (*workItemCaseJQLMatchResult, error) {
				if marked != visited {
					t.Errorf("next batch started with %d marks for %d earlier conditions", marked, visited)
				}
				if len(args.Items) > 50 {
					t.Errorf("matching activity received %d conditions, want at most 50", len(args.Items))
				}
				sizes = append(sizes, len(args.Items))
				result := &workItemCaseJQLMatchResult{}
				for i, item := range args.Items {
					if item.WorkItemKey != fmt.Sprintf("TEST-%d", visited) || item.ConnectionName != "example" || item.JQL != "status = Done" {
						t.Errorf("condition %d = %+v", visited, item)
					}
					visited++
					result.MatchingIndices = append(result.MatchingIndices, i)
					result.MatchValues = append(result.MatchValues, item.JQL)
				}
				return result, nil
			}, activity.RegisterOptions{Name: "jira/workitem.case_jql_match"})
			env.ExecuteWorkflow(w.Workflows[reg.WorkflowName])
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var wantSizes []int
			for remaining := count; remaining > 0; remaining -= 50 {
				wantSizes = append(wantSizes, min(remaining, 50))
			}
			if !slices.Equal(sizes, wantSizes) || visited != count || marked != count {
				t.Fatalf("sizes=%v visited=%d marked=%d; want sizes=%v count=%d", sizes, visited, marked, wantSizes, count)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestJiraPollerWakesTheMatchingWaiter(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	w := workertest.NewRecordingWorker()
	m := &Module{}
	m.registerWorkItemCaseJQLPoller(w, signalstore.New(&signalstore.ModuleConfig{}, w, nil, nil, ""), 5*time.Minute)

	waiter := func(name, id string) signalstore.Signal {
		return signalstore.Signal{ID: uuid.New(), WorkflowID: name, RunID: "run", Metadata: map[string]any{
			"connection_name": "example", "work_item_key": name, "work_item_id": id, "jql": "status = Done",
		}}
	}
	// The first waiter has no work item ID, so its condition cannot be checked.
	rows := []signalstore.Signal{waiter("INCOMPLETE-1", ""), waiter("FAILS-2", "2"), waiter("OPEN-3", "3"), waiter("DONE-4", "4")}
	env.OnSignalExternalWorkflow("default-test-namespace", "DONE-4", "run", rows[3].ID.String(), "status = Done").Return(nil).Once()
	env.RegisterActivityWithOptions(func(context.Context, map[string]any) (any, error) {
		return struct{ Signals []signalstore.Signal }{rows}, nil
	}, activity.RegisterOptions{Name: "signalstore/query_signals"})
	var marked []string
	env.RegisterActivityWithOptions(func(_ context.Context, args signalstore.MarkSignalArgs) (*signalstore.MarkSignalResult, error) {
		marked = append(marked, args.SignalName)
		return &signalstore.MarkSignalResult{}, nil
	}, activity.RegisterOptions{Name: "signalstore/mark_signal"})
	env.RegisterActivityWithOptions(func(_ context.Context, args workItemCaseJQLMatchArgs) (*workItemCaseJQLMatchResult, error) {
		result := &workItemCaseJQLMatchResult{}
		for i, item := range args.Items {
			switch item.WorkItemKey {
			case "FAILS-2":
				result.Errors = append(result.Errors, "FAILS-2: bad query")
			case "DONE-4":
				result.MatchingIndices = append(result.MatchingIndices, i)
				result.MatchValues = append(result.MatchValues, item.JQL)
			}
		}
		return result, nil
	}, activity.RegisterOptions{Name: "jira/workitem.case_jql_match"})

	env.ExecuteWorkflow(w.Workflows[m.caseJQLPollerReg.WorkflowName])
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "FAILS-2: bad query") {
		t.Errorf("poller error = %v, want the failed condition reported", err)
	}
	if !slices.Equal(marked, []string{rows[3].ID.String()}) {
		t.Errorf("marked signals = %v, want only DONE-4", marked)
	}
	env.AssertExpectations(t)
}

func TestCaseJQLMatchIsolatesFailedConditions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		body, _ := io.ReadAll(r.Body)
		query, _ := url.QueryUnescape(r.URL.RawQuery)
		switch request := query + string(body); {
		case strings.HasSuffix(r.URL.Path, "/serverInfo"):
			fmt.Fprint(w, `{"deploymentType":"Cloud"}`)
		case strings.Contains(request, "DELETED-1"):
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"errorMessages":["An issue with key 'DELETED-1' does not exist."]}`)
		case strings.Contains(request, "BROKEN-2"):
			w.WriteHeader(http.StatusInternalServerError)
		case strings.Contains(request, "DONE-4"):
			fmt.Fprint(w, `{"issues":[{"id":"4","key":"DONE-4"}]}`)
		default:
			fmt.Fprint(w, `{"issues":[]}`)
		}
	}))
	defer server.Close()
	w := &recordingWorker{activities: map[string]any{}}
	registerPollerActivities(w, newJiraClientProvider(map[string]*ConnectionConfig{"example": basicJiraConnection(server.URL)}))
	match := w.activities[ModuleName+"/"+ActivityWorkItemCaseJQLMatch].(func(context.Context, workItemCaseJQLMatchArgs) (*workItemCaseJQLMatchResult, error))

	item := func(connection, key string) workItemCaseJQLMatchItem {
		return workItemCaseJQLMatchItem{ConnectionName: connection, WorkItemKey: key, WorkItemID: "1", JQL: "status = Done"}
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterActivity(match)
	encoded, err := env.ExecuteActivity(match, workItemCaseJQLMatchArgs{Items: []workItemCaseJQLMatchItem{
		item("example", "DELETED-1"), item("example", "BROKEN-2"), item("removed", "TEST-3"), {}, item("example", "DONE-4"), item("example", "OPEN-5"),
	}})
	if err != nil {
		t.Fatalf("one failed condition failed the batch: %v", err)
	}
	var got workItemCaseJQLMatchResult
	if err := encoded.Get(&got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.MatchingIndices, []int{4}) || !slices.Equal(got.MatchValues, []string{"status = Done"}) {
		t.Errorf("matches = %v %v, want only index 4", got.MatchingIndices, got.MatchValues)
	}
	for i, key := range []string{"DELETED-1", "BROKEN-2", "TEST-3"} {
		if len(got.Errors) != 3 || !strings.Contains(got.Errors[i], key) {
			t.Fatalf("errors = %q, want one each for DELETED-1, BROKEN-2 and TEST-3", got.Errors)
		}
	}
}
