// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const indexerTenantRunID = "tenant-a:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:bulk-reindex-1"

type indexerTenantClient struct {
	client.Client
	queryCalls, executeCalls, describeCalls int
	describeErr                             error
	legacyOwner                             bool
	launchArgs                              BulkReindexArgs
}

func (c *indexerTenantClient) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describeCalls++
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	attributes := map[string]*commonpb.Payload{}
	if !c.legacyOwner {
		attributes[core.SearchAttributeTenantUUID] = &commonpb.Payload{Data: []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)}
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution:        &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: "verified-run"},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: attributes},
	}}, nil
}

func (c *indexerTenantClient) QueryWorkflow(context.Context, string, string, string, ...interface{}) (converter.EncodedValue, error) {
	c.queryCalls++
	return indexerTenantValue{}, nil
}

type indexerTenantValue struct{}

func (indexerTenantValue) HasValue() bool            { return true }
func (indexerTenantValue) Get(out interface{}) error { return json.Unmarshal([]byte(`{}`), out) }

func (c *indexerTenantClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ interface{}, args ...interface{}) (client.WorkflowRun, error) {
	c.launchArgs = args[0].(BulkReindexArgs)
	c.executeCalls++
	return indexerTenantRun{id: opts.ID}, nil
}

type indexerTenantRun struct {
	client.WorkflowRun
	id string
}

func (r indexerTenantRun) GetID() string    { return r.id }
func (r indexerTenantRun) GetRunID() string { return "run-1" }

type boundedDescribeClient struct {
	client.Client
	started   chan struct{}
	release   chan struct{}
	foreignID string
	active    atomic.Int32
	maxActive atomic.Int32
	describes atomic.Int32
	executes  atomic.Int32
}

func (c *boundedDescribeClient) DescribeWorkflowExecution(ctx context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describes.Add(1)
	if workflowID == c.foreignID {
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: "verified-run"},
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				core.SearchAttributeTenantUUID: {Data: []byte(`"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"`)},
			}},
		}}, nil
	}
	active := c.active.Add(1)
	defer c.active.Add(-1)
	for {
		max := c.maxActive.Load()
		if active <= max || c.maxActive.CompareAndSwap(max, active) {
			break
		}
	}
	c.started <- struct{}{}
	select {
	case <-c.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: "verified-run"},
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			core.SearchAttributeTenantUUID: {Data: []byte(`"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"`)},
		}},
	}}, nil
}

func (c *boundedDescribeClient) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	c.executes.Add(1)
	return indexerTenantRun{id: opts.ID}, nil
}

func TestBulkReindexDescribeChecksBounded(t *testing.T) {
	const targetCount = 40
	fake := &boundedDescribeClient{started: make(chan struct{}, targetCount), release: make(chan struct{})}
	workflows := make([]WorkflowIdentifier, targetCount)
	for i := range workflows {
		workflows[i].WorkflowID = fmt.Sprintf("target-%d", i)
	}
	body, err := json.Marshal(BulkReindexArgs{Workflows: workflows})
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")},
		TenantID:        "tenant-a",
	})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/bulk", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		StartBulkReindexHandler(workflowexec.NewTenantExecutor(workflowexec.ModeMulti), func(context.Context) client.Client { return fake }, "queue", "bulk-", "bulk-reindex")(rec, req)
		close(done)
	}()
	released := false
	defer func() {
		if !released {
			close(fake.release)
		}
		<-done
	}()
	for i := 0; i < bulkReindexDescribeLimit; i++ {
		select {
		case <-fake.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d Describe calls entered concurrently, want %d", i, bulkReindexDescribeLimit)
		}
	}
	select {
	case <-fake.started:
		t.Fatalf("more than %d Describes entered concurrently", bulkReindexDescribeLimit)
	case <-time.After(30 * time.Millisecond):
	}
	if fake.executes.Load() != 0 {
		t.Fatal("batch started before all target Describes completed")
	}
	close(fake.release)
	released = true
	<-done
	if rec.Code != http.StatusOK || fake.describes.Load() != targetCount || fake.executes.Load() != 1 || fake.maxActive.Load() != bulkReindexDescribeLimit {
		t.Fatalf("status=%d describes=%d executes=%d max active=%d: %s", rec.Code, fake.describes.Load(), fake.executes.Load(), fake.maxActive.Load(), rec.Body.String())
	}
}

func TestBulkReindexStopsAfterForeignTarget(t *testing.T) {
	const targetCount = 1000
	fake := &boundedDescribeClient{started: make(chan struct{}, targetCount), release: make(chan struct{}), foreignID: "foreign"}
	workflows := make([]WorkflowIdentifier, targetCount)
	workflows[0].WorkflowID = fake.foreignID
	for i := 1; i < len(workflows); i++ {
		workflows[i].WorkflowID = fmt.Sprintf("target-%d", i)
	}
	body, err := json.Marshal(BulkReindexArgs{Workflows: workflows})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ctx = tenant.NewContext(ctx, &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")},
		TenantID:        "tenant-a",
	})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/bulk", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	StartBulkReindexHandler(workflowexec.NewTenantExecutor(workflowexec.ModeMulti), func(context.Context) client.Client { return fake }, "queue", "bulk-", "bulk-reindex")(rec, req)
	if rec.Code != http.StatusNotFound || fake.executes.Load() != 0 || fake.active.Load() != 0 || fake.describes.Load() >= targetCount {
		t.Fatalf("status=%d describes=%d executes=%d active=%d: %s", rec.Code, fake.describes.Load(), fake.executes.Load(), fake.active.Load(), rec.Body.String())
	}
}

func TestBulkReindexMissingTargetRemainsBatchResult(t *testing.T) {
	for _, mode := range []workflowexec.Mode{workflowexec.ModeSingle, workflowexec.ModeMulti} {
		t.Run(string(mode), func(t *testing.T) {
			fake := &indexerTenantClient{describeErr: serviceerror.NewNotFound("expired")}
			getClient := func(context.Context) client.Client { return fake }
			tenantUUID, tenantID := tenant.DefaultTenantUUID, tenant.DefaultTenantID
			if mode == workflowexec.ModeMulti {
				tenantUUID, tenantID = uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), "tenant-a"
			}
			ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
				SelectedTenants: []uuid.UUID{tenantUUID},
				TenantID:        tenantID,
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/bulk", bytes.NewReader([]byte(`{"workflows":[{"workflow_id":"missing"},{"workflow_id":""}]}`)))
			rec := httptest.NewRecorder()
			StartBulkReindexHandler(workflowexec.NewTenantExecutor(mode), getClient, "queue", "bulk-", "bulk-reindex")(rec, req)
			if rec.Code != http.StatusOK || fake.executeCalls != 1 {
				t.Fatalf("status = %d, execute calls = %d: %s", rec.Code, fake.executeCalls, rec.Body.String())
			}
			if len(fake.launchArgs.PreflightErrors) != 2 || fake.launchArgs.PreflightErrors[0].WorkflowID != "missing" {
				t.Fatalf("expected both target failures: %+v", fake.launchArgs.PreflightErrors)
			}
			if len(fake.launchArgs.Workflows) != 0 {
				t.Fatalf("worker received missing targets: %+v", fake.launchArgs.Workflows)
			}
			if fake.describeCalls != 1 {
				t.Fatalf("Describe calls = %d, want 1", fake.describeCalls)
			}
		})
	}
}

func TestBulkReindexStopsOnUnverifiedTarget(t *testing.T) {
	fake := &indexerTenantClient{describeErr: errors.New("describe unavailable")}
	getClient := func(context.Context) client.Client { return fake }
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")},
		TenantID:        "tenant-a",
	})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/bulk", bytes.NewReader([]byte(`{"workflows":[{"workflow_id":"target"}]}`)))
	rec := httptest.NewRecorder()
	StartBulkReindexHandler(workflowexec.NewTenantExecutor(workflowexec.ModeMulti), getClient, "queue", "bulk-", "bulk-reindex")(rec, req)
	if rec.Code != http.StatusInternalServerError || fake.describeCalls != 1 || fake.executeCalls != 0 {
		t.Fatalf("status = %d, describe calls = %d, execute calls = %d: %s", rec.Code, fake.describeCalls, fake.executeCalls, rec.Body.String())
	}
}

func TestBulkReindexSingleTenantQueryChecksLegacyOwner(t *testing.T) {
	fake := &indexerTenantClient{legacyOwner: true}
	getClient := func(context.Context) client.Client { return fake }
	mux := http.NewServeMux()
	mux.HandleFunc("GET /bulk/{workflow_id}", QueryBulkReindexHandler(getClient))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bulk/missing", nil))
	if rec.Code != http.StatusOK || fake.describeCalls != 1 || fake.queryCalls != 1 {
		t.Fatalf("status = %d, describe calls = %d, query calls = %d: %s", rec.Code, fake.describeCalls, fake.queryCalls, rec.Body.String())
	}
}

func TestBulkReindexHTTPRespectsSelectedTenant(t *testing.T) {
	for _, operation := range []string{"query", "start"} {
		for _, selected := range []struct {
			name string
			uuid uuid.UUID
			id   string
			want int
		}{
			{"other", uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"), "tenant-b", http.StatusNotFound},
			{"owner", uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), "tenant-a", http.StatusOK},
		} {
			t.Run(operation+"/"+selected.name, func(t *testing.T) {
				fake := &indexerTenantClient{}
				mux := http.NewServeMux()
				getClient := func(context.Context) client.Client { return fake }
				mux.HandleFunc("GET /bulk/{workflow_id}", QueryBulkReindexHandler(getClient))
				mux.HandleFunc("POST /bulk", StartBulkReindexHandler(workflowexec.NewTenantExecutor(workflowexec.ModeMulti), getClient, "queue", "bulk-", "bulk-reindex"))
				ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{SelectedTenants: []uuid.UUID{selected.uuid}, TenantID: selected.id})
				method, path := http.MethodGet, "/bulk/"+indexerTenantRunID
				var body []byte
				if operation == "start" {
					method, path = http.MethodPost, "/bulk"
					body = []byte(`{"workflows":[{"workflow_id":"` + indexerTenantRunID + `"}]}`)
				}
				req := httptest.NewRequestWithContext(ctx, method, path, bytes.NewReader(body))
				req.Header.Set("X-Tenant-UUID", selected.uuid.String())
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != selected.want {
					t.Fatalf("status = %d, want %d: %s", rec.Code, selected.want, rec.Body.String())
				}
				if selected.name == "owner" && operation == "start" && (len(fake.launchArgs.Workflows) != 1 || fake.launchArgs.Workflows[0].RunID != "verified-run") {
					t.Fatalf("unbound target: %+v", fake.launchArgs.Workflows)
				}
				if selected.name == "other" && (fake.queryCalls != 0 || fake.executeCalls != 0) {
					t.Fatalf("cross-tenant operations: query=%d execute=%d", fake.queryCalls, fake.executeCalls)
				}
				if selected.name == "owner" && ((operation == "query" && fake.queryCalls != 1) || (operation == "start" && fake.executeCalls != 1)) {
					t.Fatalf("owner operations: query=%d execute=%d", fake.queryCalls, fake.executeCalls)
				}
			})
		}
	}
}
