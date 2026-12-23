// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

type statusPageResponse struct {
	Values     []map[string]any `json:"values"`
	IsLastPage bool             `json:"isLastPage"`
}

func TestGetStatusServiceManagementUsesCustomerStatusHistory(t *testing.T) {
	tests := []struct {
		name    string
		filters []string
		want    string
	}{
		{name: "current", want: "Waiting for Support"},
		{name: "case insensitive", filters: []string{"waiting FOR support"}, want: "Waiting for Support"},
		{name: "historical", filters: []string{"Open"}, want: "Open"},
		{name: "newest matching status", filters: []string{"Open", "waiting FOR support"}, want: "Waiting for Support"},
		{name: "internal status is not customer visible", filters: []string{"Agent Working"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, offsets := newStatusHistoryServer(t, func(startAt, call int) statusPageResponse {
				if call > 2 {
					return statusPageResponse{IsLastPage: true}
				}
				switch startAt {
				case 0:
					return statusPageResponse{Values: []map[string]any{{
						"status":     "Open",
						"statusDate": map[string]any{"iso8601": "2026-06-29T10:00:00.000+0000"},
					}}}
				case 1:
					return statusPageResponse{
						Values: []map[string]any{
							{"status": "", "statusDate": map[string]any{"iso8601": "2026-06-29T12:00:00.000+0000"}},
							{"status": "Waiting for Support", "statusDate": map[string]any{"iso8601": "2026-06-29T11:00:00.000+0000"}},
						},
						IsLastPage: true,
					}
				default:
					t.Errorf("unexpected status page offset %d", startAt)
					return statusPageResponse{IsLastPage: true}
				}
			})
			defer server.Close()

			request := &LegacyRequest{
				wi:                  &WorkItem{ConnectionName: "test", Key: "DEMO-1"},
				isServiceManagement: true,
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion(smStatusHistoryVersion, workflow.DefaultVersion, 1).Return(workflow.Version(1)).Once()
			env.RegisterActivityWithOptions(
				customerRequestStatusActivity(t, server.URL),
				activity.RegisterOptions{Name: ModuleName + "/" + ActivitySMGetCustomerRequestStatus},
			)

			got, err := executeStatusWorkflow(env, request, test.filters)
			if err != nil {
				t.Fatalf("getStatus failed: %v", err)
			}
			if got != test.want {
				t.Fatalf("getStatus = %q, want %q", got, test.want)
			}
			if got := offsets(); !slices.Equal(got, []int{0, 1}) {
				t.Fatalf("status page offsets = %v, want [0 1]", got)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestGetStatusServiceManagementHistoryEdges(t *testing.T) {
	statusDate := time.Date(2026, time.June, 29, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name        string
		pages       map[int]*smGetCustomerRequestStatusResult
		want        string
		wantErr     string
		wantOffsets []int
	}{
		{
			name: "empty page terminates pagination",
			pages: map[int]*smGetCustomerRequestStatusResult{
				0: {Statuses: []smStatusHistoryEntry{{Status: "Open", StatusDate: statusDate}}},
				1: {},
			},
			want:        "Open",
			wantOffsets: []int{0, 1},
		},
		{
			name:        "empty history",
			pages:       map[int]*smGetCustomerRequestStatusResult{0: {IsLastPage: true}},
			wantErr:     "invalid status history returned",
			wantOffsets: []int{0},
		},
		{
			name: "equal timestamps preserve source order",
			pages: map[int]*smGetCustomerRequestStatusResult{0: {
				Statuses: []smStatusHistoryEntry{
					{Status: "First", StatusDate: statusDate},
					{Status: "Second", StatusDate: statusDate},
				},
				IsLastPage: true,
			}},
			want:        "First",
			wantOffsets: []int{0},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := &LegacyRequest{
				wi:                  &WorkItem{ConnectionName: "test", Key: "DEMO-1"},
				isServiceManagement: true,
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion(smStatusHistoryVersion, workflow.DefaultVersion, 1).Return(workflow.Version(1)).Once()
			var offsets []int
			env.RegisterActivityWithOptions(
				func(_ context.Context, args smGetCustomerRequestStatusArgs) (*smGetCustomerRequestStatusResult, error) {
					offsets = append(offsets, args.StartAt)
					if len(offsets) > len(test.wantOffsets) {
						return &smGetCustomerRequestStatusResult{IsLastPage: true}, nil
					}
					page, ok := test.pages[args.StartAt]
					if !ok {
						return nil, fmt.Errorf("unexpected status page offset %d", args.StartAt)
					}
					return page, nil
				},
				activity.RegisterOptions{Name: ModuleName + "/" + ActivitySMGetCustomerRequestStatus},
			)

			got, err := executeStatusWorkflow(env, request, nil)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("getStatus error = %v, want %q", err, test.wantErr)
				}
			} else if err != nil {
				t.Fatalf("getStatus failed: %v", err)
			} else if got != test.want {
				t.Fatalf("getStatus = %q, want %q", got, test.want)
			}
			if !slices.Equal(offsets, test.wantOffsets) {
				t.Fatalf("status page offsets = %v, want %v", offsets, test.wantOffsets)
			}
			env.AssertExpectations(t)
		})
	}
}

func TestWorkItemStatusHistory(t *testing.T) {
	day := func(d int) time.Time { return time.Date(2026, time.June, d, 10, 0, 0, 0, time.UTC) }
	tests := []struct {
		name    string
		pages   map[int]*smGetCustomerRequestStatusResult
		want    []smStatusHistoryEntry
		wantErr string
	}{
		{
			name: "decision made before closing is kept",
			pages: map[int]*smGetCustomerRequestStatusResult{
				0: {Statuses: []smStatusHistoryEntry{
					{Status: "Closed", StatusDate: day(4)},
					{Status: "", StatusDate: day(3)},
				}},
				2: {Statuses: []smStatusHistoryEntry{
					{Status: "Approved", StatusDate: day(2)},
					{Status: "Open", StatusDate: day(1)},
				}, IsLastPage: true},
			},
			want: []smStatusHistoryEntry{
				{Status: "Open", StatusDate: day(1)},
				{Status: "Approved", StatusDate: day(2)},
				{Status: "Closed", StatusDate: day(4)},
			},
		},
		{
			name: "equal timestamps keep the newest last",
			pages: map[int]*smGetCustomerRequestStatusResult{0: {Statuses: []smStatusHistoryEntry{
				{Status: "Closed", StatusDate: day(1)},
				{Status: "Open", StatusDate: day(1)},
			}, IsLastPage: true}},
			want: []smStatusHistoryEntry{
				{Status: "Open", StatusDate: day(1)},
				{Status: "Closed", StatusDate: day(1)},
			},
		},
		{
			name:    "empty history",
			pages:   map[int]*smGetCustomerRequestStatusResult{0: {IsLastPage: true}},
			wantErr: "invalid status history returned",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(
				func(_ context.Context, args smGetCustomerRequestStatusArgs) (*smGetCustomerRequestStatusResult, error) {
					page, ok := test.pages[args.StartAt]
					if !ok || args.ConnectionName != "test" || args.IssueKeyOrID != "DEMO-1" {
						return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("unexpected request %+v", args), "Unexpected", nil)
					}
					return page, nil
				},
				activity.RegisterOptions{Name: ModuleName + "/" + ActivitySMGetCustomerRequestStatus},
			)

			wi := &WorkItem{ConnectionName: "test", Key: "DEMO-1", ProjectTypeKey: "service_desk"}
			var got []smStatusHistoryEntry
			var current any
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				revs, err := wi.StatusHistory(ctx)
				if err != nil {
					return err
				}
				for _, rev := range revs {
					name, _ := rev.Content(messaging.FormatText)
					var date time.Time
					rev.Header(messaging.HeaderTimestamp, &date)
					got = append(got, smStatusHistoryEntry{Status: fmt.Sprint(name), StatusDate: date})
				}
				current = FieldValue(revs, "status", messaging.FormatToken)
				return nil
			})
			err := env.GetWorkflowError()
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("StatusHistory error = %v, want %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("StatusHistory failed: %v", err)
			}
			if !slices.EqualFunc(got, test.want, func(a, b smStatusHistoryEntry) bool {
				return a.Status == b.Status && a.StatusDate.Equal(b.StatusDate)
			}) {
				t.Fatalf("StatusHistory = %v, want %v", got, test.want)
			}
			if want := test.want[len(test.want)-1].Status; current != want {
				t.Fatalf("field_value(status) = %v, want the current status %q", current, want)
			}
		})
	}
}

func TestGetStatusRegularJiraUsesFactoryOwnership(t *testing.T) {
	rt := scriptrt.NewRuntime(slogt.New(t))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "regular-jira.star"})
	if err != nil {
		t.Fatalf("loading script session: %v", err)
	}
	request := (&ServiceManagementLegacyConnection{
		conn: &Connection{Name: "test", session: session},
	}).legacyRequest(&WorkItem{ConnectionName: "test", Key: "DEMO-1"})
	if request.isServiceManagement {
		t.Fatal("regular Jira request was marked as service management")
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.OnGetVersion(smStatusHistoryVersion, workflow.DefaultVersion, 1).Never()
	env.RegisterActivityWithOptions(
		func(context.Context, workItemGetArgs) (*workItemGetResult, error) {
			return &workItemGetResult{FieldMap: &atlassian.WorkItemScheme{
				Key:      request.wi.Key,
				EditMeta: &atlassian.WorkItemEditMeta{Fields: map[string]*atlassian.WorkItemFieldMetadata{}},
				Fields: map[string]any{
					"created": "2026-06-29T12:00:00.000+0000",
					"updated": "2026-06-29T12:00:00.000+0000",
					"status":  map[string]any{"id": "1", "name": "Agent Working"},
				},
			}}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemFieldMap},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, serverInfoArgs) (*serverInfoResult, error) {
			return &serverInfoResult{Info: &models.ServerInformationScheme{BaseURL: "https://jira.example.com"}}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityServerInfo},
	)
	env.RegisterActivityWithOptions(
		func(context.Context, workItemPropertiesArgs) (*workItemPropertiesResult, error) {
			return &workItemPropertiesResult{}, nil
		},
		activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemProperties},
	)

	got, err := executeStatusWorkflow(env, request, nil)
	if err != nil {
		t.Fatalf("getStatus failed: %v", err)
	}
	if got != "Agent Working" {
		t.Fatalf("getStatus = %q, want Agent Working", got)
	}
	env.AssertExpectations(t)
}

func TestSMGetCustomerRequestStatusRejectsUndatedStatus(t *testing.T) {
	tests := []struct {
		name       string
		statusDate any
	}{
		{name: "missing status date"},
		{name: "missing ISO8601", statusDate: map[string]any{"friendly": "Today"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, _ := newStatusHistoryServer(t, func(int, int) statusPageResponse {
				values := []map[string]any{{"status": ""}, {"status": "Waiting for Support"}}
				if test.statusDate != nil {
					values[1]["statusDate"] = test.statusDate
				}
				return statusPageResponse{Values: values, IsLastPage: true}
			})
			defer server.Close()

			activityFn := customerRequestStatusActivity(t, server.URL)
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.RegisterActivity(activityFn)
			_, err := env.ExecuteActivity(activityFn, smGetCustomerRequestStatusArgs{
				ConnectionName: "test",
				IssueKeyOrID:   "DEMO-1",
				StartAt:        7,
				PageSize:       50,
			})
			if err == nil {
				t.Fatal("activity succeeded, want invalid data error")
			}
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) {
				t.Fatalf("activity error type = %T, want Temporal ApplicationError: %v", err, err)
			}
			if !appErr.NonRetryable() || appErr.Type() != "InvalidData" {
				t.Fatalf("activity error = %v, want non-retryable InvalidData", appErr)
			}
			if message := appErr.Error(); !strings.Contains(message, "DEMO-1") || !strings.Contains(message, "entry 8") {
				t.Fatalf("activity error = %q, want request key and absolute entry index", message)
			}
		})
	}
}

func newStatusHistoryServer(t *testing.T, page func(startAt, call int) statusPageResponse) (*httptest.Server, func() []int) {
	t.Helper()
	var mu sync.Mutex
	var offsets []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/rest/servicedeskapi/request/DEMO-1/status" {
			http.NotFound(w, r)
			return
		}
		query := r.URL.Query()
		if query.Get("limit") != "50" {
			t.Errorf("status page limit = %q, want 50", query.Get("limit"))
		}
		var startAt int
		if _, err := fmt.Sscan(query.Get("start"), &startAt); err != nil {
			t.Errorf("status page start = %q: %v", query.Get("start"), err)
		}
		mu.Lock()
		offsets = append(offsets, startAt)
		call := len(offsets)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(page(startAt, call)); err != nil {
			t.Errorf("encoding response: %v", err)
		}
	}))
	return server, func() []int {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(offsets)
	}
}

func customerRequestStatusActivity(t *testing.T, url string) func(context.Context, smGetCustomerRequestStatusArgs) (*smGetCustomerRequestStatusResult, error) {
	t.Helper()
	worker := &recordingWorker{activities: map[string]any{}}
	registerSMActivities(worker, map[string]*ConnectionConfig{"test": basicJiraConnection(url)})
	activityFn, ok := worker.activities[ModuleName+"/"+ActivitySMGetCustomerRequestStatus].(func(context.Context, smGetCustomerRequestStatusArgs) (*smGetCustomerRequestStatusResult, error))
	if !ok {
		t.Fatal("customer request status activity was not registered with expected type")
	}
	return activityFn
}

func executeStatusWorkflow(env *testsuite.TestWorkflowEnvironment, request *LegacyRequest, filters []string) (string, error) {
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		return getStatus(ctx, request, filters)
	})
	if err := env.GetWorkflowError(); err != nil {
		return "", err
	}
	var got string
	if err := env.GetWorkflowResult(&got); err != nil {
		return "", err
	}
	return got, nil
}
