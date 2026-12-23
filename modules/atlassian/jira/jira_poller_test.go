// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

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

func TestCaseJQLMatchHandlesFailedConditions(t *testing.T) {
	item := func(connection, key, jql string) workItemCaseJQLMatchItem {
		return workItemCaseJQLMatchItem{ConnectionName: connection, WorkItemKey: key, WorkItemID: "id-" + key, JQL: jql}
	}
	const done, closed = "status = Done", "status = Closed"
	tests := []struct {
		name         string
		items        []workItemCaseJQLMatchItem
		wantMatches  []int
		wantErrors   []string       // the work item each error names
		wantSearches map[string]int // by the work items in the JQL
	}{
		{
			name:         "work items with the same condition share a search",
			items:        []workItemCaseJQLMatchItem{item("example", "DONE-1", done), item("example", "OPEN-2", done), item("example", "DONE-3", closed), item("example", "DONE-4", done)},
			wantMatches:  []int{0, 2, 3},
			wantSearches: map[string]int{"key in (DONE-1, OPEN-2, DONE-4)": 1, "key = DONE-3": 1},
		},
		{
			name:         "permanent failures are set aside at once",
			items:        []workItemCaseJQLMatchItem{item("example", "DELETED-1", done), item("removed", "TEST-2", done), {}, item("example", "DONE-3", done), item("example", "OPEN-4", done)},
			wantMatches:  []int{3},
			wantErrors:   []string{"DELETED-1", "TEST-2"},
			wantSearches: map[string]int{"key in (DELETED-1, DONE-3, OPEN-4)": 1, "key = DELETED-1": 1, "key = DONE-3": 1, "key = OPEN-4": 1},
		},
		{
			name:         "a short failure is retried",
			items:        []workItemCaseJQLMatchItem{item("example", "BUSY-1", done), item("example", "DONE-3", done)},
			wantMatches:  []int{0, 1},
			wantSearches: map[string]int{"key in (BUSY-1, DONE-3)": 2},
		},
		{
			name:         "a lasting failure does not hold up the match",
			items:        []workItemCaseJQLMatchItem{item("example", "BROKEN-1", closed), item("example", "DONE-3", done)},
			wantMatches:  []int{1},
			wantErrors:   []string{"BROKEN-1"},
			wantSearches: map[string]int{"key = BROKEN-1": 3, "key = DONE-3": 3},
		},
		{
			name:         "a connection that hangs does not use up the time of the others",
			items:        []workItemCaseJQLMatchItem{item("hanging", "HANGS-1", done), item("hanging", "HANGS-1", closed), item("example", "DONE-3", done)},
			wantMatches:  []int{2},
			wantErrors:   []string{"HANGS-1", "HANGS-1"},
			wantSearches: map[string]int{"key = HANGS-1": 6, "key = DONE-3": 3},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			searches := map[string]int{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/serverInfo") {
					fmt.Fprint(w, `{"deploymentType":"Cloud"}`)
					return
				}
				body, _ := io.ReadAll(r.Body)
				query, _ := url.QueryUnescape(r.URL.RawQuery)
				searched := regexp.MustCompile(`key (= [A-Z]+-[0-9]|in \([^)]*\))`).FindString(query + string(body))
				mu.Lock()
				searches[searched]++
				first := searches[searched] == 1
				mu.Unlock()
				switch {
				case strings.Contains(searched, "HANGS"):
					<-r.Context().Done()
				case strings.Contains(searched, "DELETED-1"):
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(w, `{"errorMessages":["An issue with key 'DELETED-1' does not exist."]}`)
				case strings.Contains(searched, "BUSY-1") && first:
					w.WriteHeader(http.StatusServiceUnavailable)
				case strings.Contains(searched, "BROKEN-1"):
					w.WriteHeader(http.StatusBadGateway)
					fmt.Fprint(w, "<html>"+strings.Repeat("Bad gateway ", 10_000))
				default:
					var issues []string
					for _, key := range regexp.MustCompile(`[A-Z]+-[0-9]`).FindAllString(searched, -1) {
						if !strings.HasPrefix(key, "OPEN") {
							issues = append(issues, fmt.Sprintf(`{"id":"id-%s"}`, key))
						}
					}
					fmt.Fprintf(w, `{"issues":[%s]}`, strings.Join(issues, ","))
				}
			}))
			defer server.Close()
			hanging := basicJiraConnection(server.URL + "/hanging")
			getSharedHTTPClient(hanging.URL).Timeout = 100 * time.Millisecond
			w := &recordingWorker{activities: map[string]any{}}
			registerPollerActivities(w, newJiraClientProvider(map[string]*ConnectionConfig{"example": basicJiraConnection(server.URL), "hanging": hanging}))
			name := ModuleName + "/" + ActivityWorkItemCaseJQLMatch
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(w.activities[name], activity.RegisterOptions{Name: name})

			var got *workItemCaseJQLMatchResult
			env.ExecuteWorkflow(func(ctx workflow.Context) (err error) {
				got, err = executeWorkItemCaseJQLMatch(ctx, test.items)
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("a failed condition failed the batch: %v", err)
			}
			if !slices.Equal(got.MatchingIndices, test.wantMatches) {
				t.Errorf("matches = %v, want %v", got.MatchingIndices, test.wantMatches)
			}
			mu.Lock()
			defer mu.Unlock()
			if !maps.Equal(searches, test.wantSearches) {
				t.Errorf("searches = %v, want %v", searches, test.wantSearches)
			}
			if len(got.Errors) != len(test.wantErrors) {
				t.Fatalf("got %d errors, want one each for %v", len(got.Errors), test.wantErrors)
			}
			for i, key := range test.wantErrors {
				if msg := got.Errors[i]; !strings.Contains(msg, key) || !strings.Contains(msg, "status = ") || len(msg) > 1000 {
					t.Errorf("error of %d bytes = %.300q, want a short one naming %s and its condition", len(msg), msg, key)
				}
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCaseJQLMatchKeepsConnectionsApart(t *testing.T) {
	tests := []struct {
		name     string
		busy     []string // the connection of each condition Jira is slow to answer
		answer   time.Duration
		wantTook time.Duration // an attempt that takes a minute loses its matches
	}{
		{name: "several connections hang", busy: []string{"first", "second", "third"}, answer: time.Hour, wantTook: 30 * time.Second},
		{name: "one connection is slow for every condition", busy: slices.Repeat([]string{"first"}, workItemCaseJQLBatchSize-1), answer: 5 * time.Second, wantTook: 45 * time.Second},
	}
	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				site := fmt.Sprintf("https://site-%d.example.com", i)
				getSharedHTTPClient(site).Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if err := r.Context().Err(); err != nil {
						return nil, err
					}
					body := `{"deploymentType":"Cloud"}`
					if !strings.HasSuffix(r.URL.Path, "/serverInfo") {
						body = `{"issues":[{"id":"1","key":"DONE-1"}]}`
						if search, _ := io.ReadAll(r.Body); strings.Contains(string(search), "BUSY-1") {
							select {
							case <-time.After(test.answer):
							case <-r.Context().Done():
								return nil, r.Context().Err()
							}
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
				})
				configs := map[string]*ConnectionConfig{"healthy": basicJiraConnection(site)}
				var items []workItemCaseJQLMatchItem
				for i, connection := range test.busy {
					configs[connection] = basicJiraConnection(site)
					items = append(items, workItemCaseJQLMatchItem{ConnectionName: connection, WorkItemKey: "BUSY-1", WorkItemID: "2", JQL: fmt.Sprintf("status = %d", i)})
				}
				items = append(items, workItemCaseJQLMatchItem{ConnectionName: "healthy", WorkItemKey: "DONE-1", WorkItemID: "1", JQL: "status = Done"})

				start := time.Now()
				matched, errs := matchWorkItemCaseJQLs(t.Context(), newJiraClientProvider(configs), items)
				if took := time.Since(start); took != test.wantTook {
					t.Errorf("the check took %s, want %s", took, test.wantTook)
				}
				if last := len(items) - 1; !matched[last] {
					t.Errorf("the healthy connection has no match, error = %v", errs[last])
				}
			})
		})
	}
}

func TestCaseJQLMatchGetsPastAHangingCondition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const site = "https://hanging-condition.example.com"
		getSharedHTTPClient(site).Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			body := `{"deploymentType":"Cloud"}`
			if !strings.HasSuffix(r.URL.Path, "/serverInfo") {
				if search, _ := io.ReadAll(r.Body); strings.Contains(string(search), "text ~ slow") {
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				body = `{"issues":[{"id":"2"}]}`
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
		})
		clients := newJiraClientProvider(map[string]*ConnectionConfig{"example": basicJiraConnection(site)})
		items := []workItemCaseJQLMatchItem{
			{ConnectionName: "example", WorkItemKey: "OPEN-1", WorkItemID: "1", JQL: "text ~ slow"},
			{ConnectionName: "example", WorkItemKey: "DONE-2", WorkItemID: "2", JQL: "status = Done"},
		}
		// The order of the conditions is random, so look more than once.
		for range 20 {
			if matched, _ := matchWorkItemCaseJQLs(t.Context(), clients, items); !matched[1] {
				t.Fatal("the hanging condition held up the other one")
			}
		}
	})
}
