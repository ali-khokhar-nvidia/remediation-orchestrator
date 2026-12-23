// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/ctreminiom/go-atlassian/v2/jira/sm"
	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ActivitySMGetServiceDesk           = "sm.get_service_desk"
	ActivitySMGetRequestType           = "sm.get_request_type"
	ActivitySMGetCustomerRequest       = "sm.get_customer_request"
	ActivitySMGetCustomerRequestStatus = "sm.get_customer_request_status"
	ActivitySMRequestTypePage          = "sm.request_type_page"
	ActivitySMQueryFieldDefinitions    = "sm.query_field_definitions"
	ActivitySMCreateRequest            = "sm.create_request"
)

type (
	smGetServiceDeskArgs struct {
		ConnectionName string
		// KeyOrID is the numeric service desk id or the project key
		// (e.g. "DEMO"). Atlassian's GET /servicedeskapi/servicedesk/{id}
		// endpoint accepts either form.
		KeyOrID string
	}
	smGetServiceDeskResult struct {
		ServiceDeskID string
		ProjectID     string
		ProjectKey    string
		ProjectName   string
	}
	smGetRequestTypeArgs struct {
		ConnectionName string
		ServiceDeskID  string
		RequestTypeID  string
	}
	smGetRequestTypeResult struct {
		ID          string
		Name        string
		Description string
		IssueTypeID string
	}
	smGetCustomerRequestArgs struct {
		ConnectionName string
		IssueKeyOrID   string
	}
	smGetCustomerRequestResult struct {
		ServiceDeskID          string
		RequestTypeID          string
		RequestTypeName        string
		RequestTypeDescription string
	}
	smGetCustomerRequestStatusArgs struct {
		ConnectionName string
		IssueKeyOrID   string
		StartAt        int
		PageSize       int
	}
	smStatusHistoryEntry struct {
		// Status is empty for non-transition writes emitted by Jira automation.
		Status     string
		StatusDate time.Time
	}
	smGetCustomerRequestStatusResult struct {
		Statuses   []smStatusHistoryEntry
		IsLastPage bool
	}
	smRequestTypePageArgs struct {
		ConnectionName string
		ServiceDeskID  string
		StartAt        int
		PageSize       int
	}
	smRequestTypePageResult struct {
		// Slim on purpose — go-atlassian's full RequestTypeScheme carries
		// Links and other heavy fields that would inflate Temporal history.
		RequestTypes []requestTypeInfo
		IsLastPage   bool
	}
	requestTypeInfo struct {
		ID          string
		Name        string
		Description string
		IssueTypeID string
	}
	smQueryFieldDefinitionsArgs struct {
		ConnectionName string
		ServiceDeskID  string
		RequestTypeID  string
	}
	smQueryFieldDefinitionsResult struct {
		Fields []*models.RequestTypeFieldScheme
	}
	smCreateRequestArgs struct {
		ConnectionName string
		Payload        *models.CreateCustomerRequestPayloadScheme
	}
	smCreateRequestResult struct {
		IssueKey string
		IssueID  string
	}
)

func executeSMGetServiceDesk(ctx workflow.Context, connectionName, keyOrID string) (*smGetServiceDeskResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[smGetServiceDeskArgs, smGetServiceDeskResult](
		ModuleName, ActivitySMGetServiceDesk, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, smGetServiceDeskArgs{
		ConnectionName: connectionName,
		KeyOrID:        keyOrID,
	}).Get(ctx)
}

func executeSMGetRequestType(ctx workflow.Context, connectionName, serviceDeskID, requestTypeID string) (*smGetRequestTypeResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[smGetRequestTypeArgs, smGetRequestTypeResult](
		ModuleName, ActivitySMGetRequestType, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, smGetRequestTypeArgs{
		ConnectionName: connectionName,
		ServiceDeskID:  serviceDeskID,
		RequestTypeID:  requestTypeID,
	}).Get(ctx)
}

func executeSMGetCustomerRequest(ctx workflow.Context, connectionName, issueKeyOrID string) (*smGetCustomerRequestResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[smGetCustomerRequestArgs, smGetCustomerRequestResult](
		ModuleName, ActivitySMGetCustomerRequest, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, smGetCustomerRequestArgs{
		ConnectionName: connectionName,
		IssueKeyOrID:   issueKeyOrID,
	}).Get(ctx)
}

func executeSMRequestTypePage(ctx workflow.Context, connectionName, serviceDeskID string, startAt, pageSize int) (*smRequestTypePageResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[smRequestTypePageArgs, smRequestTypePageResult](
		ModuleName, ActivitySMRequestTypePage, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, smRequestTypePageArgs{
		ConnectionName: connectionName,
		ServiceDeskID:  serviceDeskID,
		StartAt:        startAt,
		PageSize:       pageSize,
	}).Get(ctx)
}

// getAllRequestTypes drives the per-page activity until the SD's catalog
// is exhausted, matching the pagination model used elsewhere in this
// package (one activity invocation per page).
func getAllRequestTypes(ctx workflow.Context, connectionName, serviceDeskID string) ([]requestTypeInfo, error) {
	const pageSize = 50
	var out []requestTypeInfo
	for start := 0; ; {
		result, err := executeSMRequestTypePage(ctx, connectionName, serviceDeskID, start, pageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, result.RequestTypes...)
		if result.IsLastPage || len(result.RequestTypes) == 0 {
			return out, nil
		}
		start += len(result.RequestTypes)
	}
}

func executeSMQueryFieldDefinitions(ctx workflow.Context, connectionName, serviceDeskID, requestTypeID string) ([]*models.RequestTypeFieldScheme, error) {
	fn := temporalutil.NewExecuteActivityFunc[smQueryFieldDefinitionsArgs, smQueryFieldDefinitionsResult](
		ModuleName, ActivitySMQueryFieldDefinitions, nil, temporalutil.DefaultFastTimeout)
	result, err := fn(ctx, smQueryFieldDefinitionsArgs{
		ConnectionName: connectionName,
		ServiceDeskID:  serviceDeskID,
		RequestTypeID:  requestTypeID,
	}).Get(ctx)
	if err != nil {
		return nil, err
	}
	return result.Fields, nil
}

func executeSMCreateRequest(ctx workflow.Context, connectionName string, payload *models.CreateCustomerRequestPayloadScheme) (*smCreateRequestResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[smCreateRequestArgs, smCreateRequestResult](
		ModuleName, ActivitySMCreateRequest, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, smCreateRequestArgs{
		ConnectionName: connectionName,
		Payload:        payload,
	}).Get(ctx)
}

// atoiIDs parses the (service desk id, request type id) pair for the
// go-atlassian SM SDK, which insists on int even though Atlassian's REST
// surface treats them as strings. Failures propagate the underlying err.
func atoiIDs(serviceDeskID, requestTypeID string) (int, int, error) {
	sdID, err := strconv.Atoi(serviceDeskID)
	if err != nil {
		return 0, 0, fmt.Errorf("non-numeric service desk id %q: %w", serviceDeskID, err)
	}
	rtID, err := strconv.Atoi(requestTypeID)
	if err != nil {
		return 0, 0, fmt.Errorf("non-numeric request type id %q: %w", requestTypeID, err)
	}
	return sdID, rtID, nil
}

// reconcileSMFields splits revisions into portal fields and leftovers.
//
// Field revisions whose name/id is in fieldDefs are coerced and added to the
// returned portal payload. All other revisions (comments, attachments, links,
// fields outside the RT schema) are returned as leftover for a post-create
// write. "Request Type" is routing-only and is skipped from both buckets.
func reconcileSMFields(ctx workflow.Context, fieldDefs []*models.RequestTypeFieldScheme, revisions []*messaging.Revision) (portalFields map[string]any, leftover []*messaging.Revision, err error) {
	toIdentifier := func(s string) string {
		var sb strings.Builder
		sb.WriteString("IDENT")
		for i, c := range strings.ToLower(s) {
			if i == 0 && unicode.IsNumber(c) {
				sb.WriteRune('_')
			}
			if !unicode.IsLetter(c) && !unicode.IsNumber(c) {
				sb.WriteRune('_')
				continue
			}
			sb.WriteRune(c)
		}
		return sb.String()
	}

	reconciler := make(map[string]*models.RequestTypeFieldScheme, len(fieldDefs)*3)
	for _, f := range fieldDefs {
		reconciler[strings.ToLower(f.FieldID)] = f
		reconciler[strings.ToLower(f.Name)] = f
		reconciler[toIdentifier(f.Name)] = f
	}

	portalFields = make(map[string]any)
	for _, rev := range revisions {
		if rev.Element() != messaging.ElementField {
			leftover = append(leftover, rev)
			continue
		}
		k, ok := rev.Key()
		if !ok || k == "Request Type" {
			continue
		}
		scheme, ok := reconciler[strings.ToLower(k)]
		if !ok {
			if scheme, ok = reconciler["IDENT"+strings.ToLower(k)]; !ok {
				leftover = append(leftover, rev)
				continue
			}
		}
		v := smRevisionValue(rev, scheme.JiraSchema)
		if v == nil {
			continue
		}
		validValues := atlassian.CoerceToArray(scheme.ValidValues)
		value, err := atlassian.ReconcileFieldValue(ctx, v, scheme.JiraSchema, validValues)
		if err != nil {
			return nil, nil, fmt.Errorf("could not reconcile field %q: %w", k, err)
		}
		portalFields[scheme.FieldID] = value
	}
	return portalFields, leftover, nil
}

// smRevisionValue extracts the best-typed value from rev for a given SM field
// schema, trying richer formats before falling back to plain text so that
// ReconcileFieldValue receives a native Go type rather than always a string.
func smRevisionValue(rev *messaging.Revision, schema *models.RequestTypeJiraSchema) any {
	try := func(formats ...string) any {
		for _, f := range formats {
			if v, ok := rev.Content(f); ok {
				return v
			}
		}
		return nil
	}
	if schema != nil {
		switch schema.Type {
		case "number":
			if v := try(messaging.FormatNumber, messaging.FormatText); v != nil {
				return v
			}
		case "date", "datetime":
			if v := try(messaging.FormatTime, messaging.FormatText); v != nil {
				return v
			}
		case "array":
			if schema.Items == "string" {
				if v := try(messaging.FormatTokenList, messaging.FormatJSON, messaging.FormatText); v != nil {
					return v
				}
			} else {
				if v := try(messaging.FormatJSON, messaging.FormatText); v != nil {
					return v
				}
			}
		case "user":
			if v := try(messaging.FormatToken, messaging.FormatEmail, messaging.FormatText); v != nil {
				return v
			}
		default:
			if v := try(messaging.FormatJSON, messaging.FormatText); v != nil {
				return v
			}
		}
	}
	return try(messaging.FormatText)
}

func registerSMActivities(w worker.Worker, configs map[string]*ConnectionConfig) {
	getSMClient := func(ctx context.Context, connName string) (*sm.Client, error) {
		cfg, ok := configs[connName]
		if !ok {
			return nil, fmt.Errorf("connection %q not found", connName)
		}
		return createSMClient(ctx, cfg)
	}

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMGetServiceDesk, func(ctx context.Context, args smGetServiceDeskArgs) (*smGetServiceDeskResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		scheme, err := atlassian.ErrorFromResponseWithValue(client.ServiceDesk.Get(ctx, args.KeyOrID))
		if err != nil {
			return nil, fmt.Errorf("failed to get service desk %q: %w", args.KeyOrID, err)
		}
		return &smGetServiceDeskResult{
			ServiceDeskID: scheme.ID,
			ProjectID:     scheme.ProjectID,
			ProjectKey:    scheme.ProjectKey,
			ProjectName:   scheme.ProjectName,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMGetRequestType, func(ctx context.Context, args smGetRequestTypeArgs) (*smGetRequestTypeResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		sdID, rtID, err := atoiIDs(args.ServiceDeskID, args.RequestTypeID)
		if err != nil {
			return nil, err
		}
		scheme, err := atlassian.ErrorFromResponseWithValue(client.Request.Type.Get(ctx, sdID, rtID))
		if err != nil {
			return nil, fmt.Errorf("failed to get request type %s: %w", args.RequestTypeID, err)
		}
		return &smGetRequestTypeResult{
			ID:          scheme.ID,
			Name:        scheme.Name,
			Description: scheme.Description,
			IssueTypeID: scheme.IssueTypeID,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMGetCustomerRequest, func(ctx context.Context, args smGetCustomerRequestArgs) (*smGetCustomerRequestResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		req, err := atlassian.ErrorFromResponseWithValue(client.Request.Get(ctx, args.IssueKeyOrID, []string{"requestType"}))
		if err != nil {
			return nil, fmt.Errorf("failed to get customer request %q: %w", args.IssueKeyOrID, err)
		}
		if req.RequestType == nil {
			return nil, fmt.Errorf("customer request %q has no request type info", args.IssueKeyOrID)
		}
		return &smGetCustomerRequestResult{
			ServiceDeskID:          req.ServiceDeskID,
			RequestTypeID:          req.RequestType.ID,
			RequestTypeName:        req.RequestType.Name,
			RequestTypeDescription: req.RequestType.Description,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMGetCustomerRequestStatus, func(ctx context.Context, args smGetCustomerRequestStatusArgs) (*smGetCustomerRequestStatusResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		req, err := client.NewRequest(ctx, http.MethodGet,
			fmt.Sprintf("rest/servicedeskapi/request/%s/status?start=%d&limit=%d", args.IssueKeyOrID, args.StartAt, args.PageSize),
			"application/json", nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create customer request status request: %w", err)
		}
		var page models.CustomerRequestStatusPageScheme
		resp, err := client.Call(req, &page)
		if err = atlassian.ErrorFromResponse(resp, err); err != nil {
			return nil, err
		}
		statuses := make([]smStatusHistoryEntry, 0, len(page.Values))
		for i, status := range page.Values {
			var statusDate time.Time
			if status.StatusDate != nil {
				statusDate = time.Time(status.StatusDate.ISO8601)
			}
			if status.Status != "" && statusDate.IsZero() {
				return nil, temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("customer request %q status entry %d has no status date", args.IssueKeyOrID, args.StartAt+i),
					"InvalidData", nil)
			}
			statuses = append(statuses, smStatusHistoryEntry{Status: status.Status, StatusDate: statusDate})
		}
		return &smGetCustomerRequestStatusResult{Statuses: statuses, IsLastPage: page.IsLastPage}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMRequestTypePage, func(ctx context.Context, args smRequestTypePageArgs) (*smRequestTypePageResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		sdID, err := strconv.Atoi(args.ServiceDeskID)
		if err != nil {
			return nil, fmt.Errorf("non-numeric service desk id %q: %w", args.ServiceDeskID, err)
		}
		page, err := atlassian.ErrorFromResponseWithValue(client.Request.Type.Gets(ctx, sdID, 0, args.StartAt, args.PageSize))
		if err != nil {
			return nil, fmt.Errorf("failed to list request types for SD %s: %w", args.ServiceDeskID, err)
		}
		out := make([]requestTypeInfo, 0, len(page.Values))
		for _, rt := range page.Values {
			out = append(out, requestTypeInfo{
				ID:          rt.ID,
				Name:        rt.Name,
				Description: rt.Description,
				IssueTypeID: rt.IssueTypeID,
			})
		}
		return &smRequestTypePageResult{RequestTypes: out, IsLastPage: page.IsLastPage}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMQueryFieldDefinitions, func(ctx context.Context, args smQueryFieldDefinitionsArgs) (*smQueryFieldDefinitionsResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		sdID, rtID, err := atoiIDs(args.ServiceDeskID, args.RequestTypeID)
		if err != nil {
			return nil, err
		}
		payload, err := atlassian.ErrorFromResponseWithValue(client.Request.Type.Fields(ctx, sdID, rtID))
		if err != nil {
			return nil, fmt.Errorf("failed to get field definitions for request type %s: %w", args.RequestTypeID, err)
		}
		return &smQueryFieldDefinitionsResult{Fields: payload.RequestTypeFields}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivitySMCreateRequest, func(ctx context.Context, args smCreateRequestArgs) (*smCreateRequestResult, error) {
		client, err := getSMClient(ctx, args.ConnectionName)
		if err != nil {
			return nil, fmt.Errorf("failed to create SM client: %w", err)
		}
		scheme, err := atlassian.ErrorFromResponseWithValue(client.Request.Create(ctx, args.Payload))
		if err != nil {
			return nil, fmt.Errorf("failed to create customer request: %w", err)
		}
		return &smCreateRequestResult{IssueKey: scheme.IssueKey, IssueID: scheme.IssueID}, nil
	}, temporalutil.DefaultFastTimeout)
}

// createSMClient creates a Jira Service Management API client from connection config.
// Contained to jira.sm.* code paths only.
func createSMClient(_ context.Context, cfg *ConnectionConfig) (*sm.Client, error) {
	smClient, err := sm.New(getSharedHTTPClient(cfg.URL), cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("failed to create SM client for %s: %w", cfg.URL, err)
	}
	if err = cfg.Authentication.Configure(smClient.Auth); err != nil {
		return nil, fmt.Errorf("failed to configure SM client authentication: %w", err)
	}
	return smClient, nil
}

// getSMStatusHistory reads every page of a request's customer-facing status history, newest first.
// Entries with an empty Status are kept, see smStatusHistoryEntry.
func getSMStatusHistory(ctx workflow.Context, connectionName, issueKeyOrID string) ([]smStatusHistoryEntry, error) {
	const pageSize = 50
	fn := temporalutil.NewExecuteActivityFunc[smGetCustomerRequestStatusArgs, smGetCustomerRequestStatusResult](
		ModuleName, ActivitySMGetCustomerRequestStatus, nil, temporalutil.DefaultFastTimeout)
	var statuses []smStatusHistoryEntry
	for startAt := 0; ; {
		result, err := fn(ctx, smGetCustomerRequestStatusArgs{
			ConnectionName: connectionName,
			IssueKeyOrID:   issueKeyOrID,
			StartAt:        startAt,
			PageSize:       pageSize,
		}).Get(ctx)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, result.Statuses...)
		if result.IsLastPage || len(result.Statuses) == 0 {
			break
		}
		startAt += len(result.Statuses)
	}
	// A request always has at least its first status.
	if len(statuses) == 0 {
		return nil, errors.New("invalid status history returned")
	}
	slices.SortStableFunc(statuses, func(a, b smStatusHistoryEntry) int {
		return b.StatusDate.Compare(a.StatusDate)
	})
	return statuses, nil
}
