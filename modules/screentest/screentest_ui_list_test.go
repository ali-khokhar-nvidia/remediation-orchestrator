// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"html"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/mocks"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestScreenTestRunActionsKeepTheTenant(t *testing.T) {
	tests := []struct {
		name                      string
		workflowID, runID, tenant string
		want                      []string
	}{
		{
			name: "tenant set", workflowID: "wf-1", runID: "run-1", tenant: "tenant-a",
			want: []string{
				`<form action="/screen-test/cancel/wf-1/run-1?tenant=tenant-a" method="POST"`,
				`<a href="/screen-test/new/clone/wf-1?includeNodes=true&amp;tenant=tenant-a">`,
				`<a href="/screen-test/new/clone/wf-1?includeNodes=false&amp;tenant=tenant-a">`,
			},
		},
		{
			name: "no tenant", workflowID: "wf-1", runID: "run-1",
			want: []string{
				`<form action="/screen-test/cancel/wf-1/run-1" method="POST"`,
				`<a href="/screen-test/new/clone/wf-1?includeNodes=true">`,
				`<a href="/screen-test/new/clone/wf-1?includeNodes=false">`,
			},
		},
		{
			name: "tenant escaped", workflowID: "wf-1", runID: "run-1", tenant: "tenant&one",
			want: []string{
				`<form action="/screen-test/cancel/wf-1/run-1?tenant=tenant%26one" method="POST"`,
				`<a href="/screen-test/new/clone/wf-1?includeNodes=true&amp;tenant=tenant%26one">`,
			},
		},
		{
			name: "ids escaped", workflowID: "wf/1?x", runID: "run#1", tenant: "tenant-a",
			want: []string{
				`<form action="/screen-test/cancel/wf%2F1%3Fx/run%231?tenant=tenant-a" method="POST"`,
				`<a href="/screen-test/new/clone/wf%2F1%3Fx?includeNodes=true&amp;tenant=tenant-a">`,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := string(screenTestRunActions(tc.tenant, "", "")(map[string]any{
				"workflow_id":     tc.workflowID,
				"run_id":          tc.runID,
				"workflow_status": ScreenTestRunStatusRunning,
			}))
			for _, want := range tc.want {
				if !strings.Contains(out, want) {
					t.Errorf("actions cell has no %s\n%s", want, out)
				}
			}
		})
	}
}

func TestScreenTestCancelConfirmKeepsWorkflowIDAsJSString(t *testing.T) {
	workflowID := `wf');alert(1);('`
	out := string(screenTestRunActions("", "", "")(map[string]any{
		"workflow_id":     workflowID,
		"run_id":          "run-1",
		"workflow_status": ScreenTestRunStatusRunning,
	}))
	match := regexp.MustCompile(`onsubmit="([^"]*)"`).FindStringSubmatch(out)
	if match == nil {
		t.Fatalf("actions cell has no onsubmit handler\n%s", out)
	}
	want := `return confirm("Are you sure you want to cancel this workflow (wf');alert(1);(')?")`
	if got := html.UnescapeString(match[1]); got != want {
		t.Errorf("onsubmit = %s, want %s", got, want)
	}
}

func screenTestDescription(owner *uuid.UUID, workflowType, runID string) *workflowservice.DescribeWorkflowExecutionResponse {
	info := &workflow.WorkflowExecutionInfo{
		Execution: &common.WorkflowExecution{WorkflowId: "wf-1", RunId: runID},
		Type:      &common.WorkflowType{Name: workflowType},
		Status:    enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	if owner != nil {
		info.SearchAttributes = &common.SearchAttributes{IndexedFields: map[string]*common.Payload{
			core.SearchAttributeTenantUUID: {Data: []byte(`"` + owner.String() + `"`)},
		}}
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: info}
}

func TestCancelScreenTestRedirectsToTheTenantList(t *testing.T) {
	tenantUUID := uuid.MustParse("123e4567-e89b-12d3-a456-426614174000")
	tests := []struct {
		name   string
		tenant *tenant.TenantContext
		want   string
	}{
		{name: "tenant set", tenant: &tenant.TenantContext{TenantID: "tenant-a", SelectedTenants: []uuid.UUID{tenantUUID}}, want: "/screen-test?tenant=tenant-a"},
		{name: "tenant by uuid only", tenant: &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenantUUID}}, want: "/screen-test?tenant=" + tenantUUID.String()},
		{name: "no tenant", want: "/screen-test"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := mocks.NewClient(t)
			var owner *uuid.UUID
			if tc.tenant != nil {
				owner = &tenantUUID
			}
			mock.InOrder(
				client.On("DescribeWorkflowExecution", mock.Anything, "wf-1", "run-1").Return(screenTestDescription(owner, ScreenTestOrchestrationWorkflowName, "resolved"), nil).Once(),
				client.On("CancelWorkflow", mock.Anything, "wf-1", "resolved").Return(nil).Once(),
				client.On("DescribeWorkflowExecution", mock.Anything, "wf-1", "resolved").Return(&workflowservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{Status: enums.WORKFLOW_EXECUTION_STATUS_CANCELED},
				}, nil).Once(),
			)

			ctx := temporalutil.WithClient(t.Context(), client)
			if tc.tenant != nil {
				ctx = tenant.NewContext(ctx, tc.tenant)
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/screen-test/cancel/wf-1/run-1", nil)
			req.SetPathValue("workflowID", "wf-1")
			req.SetPathValue("runID", "run-1")
			rec := httptest.NewRecorder()
			(&Module{logger: slogt.New(t)}).handleCancelScreenTest(rec, req)

			if rec.Code != http.StatusSeeOther {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusSeeOther, rec.Body.String())
			}
			if got := rec.Header().Get("Location"); got != tc.want {
				t.Errorf("Location = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestScreenTestRunAccessDenied(t *testing.T) {
	selected, foreign := uuid.New(), uuid.New()
	for _, action := range []string{"clone?includeNodes=true", "clone?includeNodes=false", "cancel"} {
		t.Run(action, func(t *testing.T) {
			wantMessage := "Unable to retrieve workflow information. The workflow may not exist or has been archived."
			if action == "cancel" {
				wantMessage = http.StatusText(http.StatusNotFound)
			}
			for _, tc := range []struct {
				name string
				info *workflowservice.DescribeWorkflowExecutionResponse
				err  error
			}{
				{"missing", nil, serviceerror.NewNotFound("no such execution")},
				{"foreign", screenTestDescription(&foreign, ScreenTestOrchestrationWorkflowName, "resolved"), nil},
				{"legacy outside default tenant", screenTestDescription(nil, ScreenTestOrchestrationWorkflowName, "resolved"), nil},
				{"missing resolved ID", screenTestDescription(&selected, ScreenTestOrchestrationWorkflowName, ""), nil},
				{"owned phase", screenTestDescription(&selected, ScreenTestPhaseWorkflowName, "resolved"), nil},
			} {
				if tc.name == "owned phase" && action != "cancel" {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					client := mocks.NewClient(t)
					ctx := tenant.NewContext(temporalutil.WithClient(t.Context(), client), &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected}})
					method, selector := http.MethodGet, ""
					if action == "cancel" {
						method, selector = http.MethodPost, "requested"
					}
					client.On("DescribeWorkflowExecution", mock.Anything, "wf-1", selector).Return(tc.info, tc.err).Once()
					req := httptest.NewRequestWithContext(ctx, method, "/"+action, nil)
					req.SetPathValue("workflowID", "wf-1")
					req.SetPathValue("runID", selector)
					rec := httptest.NewRecorder()
					module := &Module{logger: slogt.New(t), wfOps: WorkflowOps{GetWorkflowArgsFn: func(context.Context, string, string, any) error {
						t.Fatal("denied clone read workflow arguments")
						return nil
					}}}
					if action == "cancel" {
						module.handleCancelScreenTest(rec, req)
					} else {
						module.handleCloneScreenTest(rec, req)
					}
					if rec.Code != http.StatusNotFound {
						t.Fatalf("status = %d, want 404", rec.Code)
					}
					if got := strings.TrimSpace(rec.Body.String()); got != wantMessage {
						t.Errorf("denial message = %q, want %q", got, wantMessage)
					}
				})
			}
		})
	}
}

func TestCloneScreenTestVerifiedRun(t *testing.T) {
	runtime, mainStore, script := registeredDispatchScript(t)
	selected := uuid.New()
	for _, tc := range []struct {
		name, includeNodes string
		owner              *uuid.UUID
	}{
		{"owned", "true", &selected},
		{"legacy default", "false", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := mocks.NewClient(t)
			ctx := temporalutil.WithClient(t.Context(), client)
			if tc.owner != nil {
				ctx = tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected}})
			}
			client.On("DescribeWorkflowExecution", mock.Anything, "wf-1", "").Return(screenTestDescription(tc.owner, ScreenTestOrchestrationWorkflowName, "resolved"), nil).Once()
			retries, reads := 1, 0
			module := &Module{
				logger: slogt.New(t), mainStore: mainStore, config: &ModuleConfig{RetryAttempts: &retries},
				wfOps: WorkflowOps{GetWorkflowArgsFn: func(_ context.Context, workflowID, runID string, out any) error {
					reads++
					if workflowID != "wf-1" || runID != "resolved" {
						t.Fatalf("read arguments for %s/%s", workflowID, runID)
					}
					*out.(*ScreenTestOptions) = ScreenTestOptions{
						ScriptName: script.Name, EntrypointName: "screen_test_dispatch",
						NodeSelection: &NodeSelectionConfig{ExplicitNodes: []string{"source-node"}},
					}
					return nil
				}, LoadEntrypointFn: core.NewWorkflowMinimal(mainStore, runtime, nil, nil).LoadEntrypoint},
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/screen-test/new/clone/wf-1?includeNodes="+tc.includeNodes, nil)
			req.SetPathValue("workflowID", "wf-1")
			rec := httptest.NewRecorder()
			module.handleCloneScreenTest(rec, req)
			body := rec.Body.String()
			if reads != 1 || rec.Code != http.StatusOK || !strings.Contains(body, "cloned-from:wf-1") || strings.Contains(body, "source-node") != (tc.includeNodes == "true") {
				t.Fatalf("clone reads = %d, status = %d, unexpected form: %s", reads, rec.Code, body)
			}
		})
	}
}
