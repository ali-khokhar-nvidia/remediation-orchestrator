// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// ServiceDesk is a JSM service desk handle: the entry point for the SM
// portal API (creating customer requests with proper request-type
// routing, finding requests by SD-scope, etc.).
//
// Generic project operations (workitem/workitems/work_type) go through
// Space — fetched via Connection.space(key) — and use the standard
// issue API. Both APIs hit the same underlying issues for JSM projects;
// the distinction is creation (SM portal sets the request-type
// customfield correctly) and discoverability (SD/RT-shaped operations
// only appear under service_desk()).
type ServiceDesk struct {
	ConnectionName string
	ProjectKey     string
	ServiceDeskID  string
}

// Resolve fills ProjectKey from the SM API if not already set. Idempotent.
func (sd *ServiceDesk) Resolve(ctx workflow.Context) error {
	if sd.ProjectKey != "" {
		return nil
	}
	result, err := executeSMGetServiceDesk(ctx, sd.ConnectionName, sd.ServiceDeskID)
	if err != nil {
		return err
	}
	sd.ProjectKey = result.ProjectKey
	return nil
}

func (sd *ServiceDesk) EnsureRequest(ctx workflow.Context, query string, create []*messaging.Revision) (*WorkItem, error) {
	if err := sd.Resolve(ctx); err != nil {
		return nil, err
	}
	scoped := ensureJQL(query)
	if scoped != "" {
		scoped = scopedJQL(fmt.Sprintf("project = %s", sd.ProjectKey), scoped)
	}
	conn := &Connection{Name: sd.ConnectionName}
	if scoped != "" {
		result, err := conn.executeSearchWorkItem(ctx, scoped)
		if err == nil {
			result.WorkItem.PublicRoles = conn.PublicRoles
			return result.WorkItem, nil
		}
		if !isNotFoundErr(err) || create == nil {
			return nil, err
		}
	}
	if create == nil {
		return nil, fmt.Errorf("insufficient information to ensure a request")
	}
	// SD-scoped create: caller supplies the "Request Type" field in
	// the create revisions; smPortalCreate extracts it and routes
	// through the SM portal so the RT customfield is set correctly.
	return smPortalCreate(ctx, sd.ConnectionName, sd.ServiceDeskID, create)
}

func (sd *ServiceDesk) SearchRequests(ctx workflow.Context, jql string) ([]*WorkItem, error) {
	if err := sd.Resolve(ctx); err != nil {
		return nil, err
	}
	conn := &Connection{Name: sd.ConnectionName}
	return conn.SearchWorkItems(ctx, scopedJQL(fmt.Sprintf("project = %s", sd.ProjectKey), jql))
}

// Info returns project metadata (project type, name, etc.). Includes
// service_desk_id so callers don't have to look it up twice.
func (sd *ServiceDesk) Info(ctx workflow.Context) (*SpaceInfo, error) {
	if err := sd.Resolve(ctx); err != nil {
		return nil, err
	}
	return fetchSpaceInfo(ctx, sd.ConnectionName, sd.ProjectKey)
}

func (sd *ServiceDesk) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"connection":      connectionFn(sd.ConnectionName),
		"key":             scriptrt.MakeStarValue("The project key.", sd.ProjectKey),
		"service_desk_id": scriptrt.MakeStarValue("The service desk id.", sd.ServiceDeskID),
		"info": scriptrt.MakeStarFn("Fetch service desk / project metadata (id, name, description, type, service_desk_id).",
			nil,
			[]scriptrt.Return{{Name: "info", Doc: "A SpaceInfo with the project's descriptive metadata."}},
			func(ctx workflow.Context) (*SpaceInfo, error) {
				return sd.Info(ctx)
			}),
		"request": scriptrt.MakeStarFn(`Find (or create) a customer request in this service desk. The find path uses standard JQL; the create path routes through the SM portal API. Caller must supply the "Request Type" field in the create revisions, or use service_desk.request_type(rt).request(...) to bind the RT at the scope level.`,
			[]scriptrt.Param{
				{Doc: "A request key/id or JQL expression.", Name: "query"},
				{Doc: "Field revisions to use when creating the request if the query finds none. Caller must include a `Request Type` field for SM portal create to succeed.", Name: "create", Optional: true, Default: ([]*messaging.Revision)(nil)},
			},
			[]scriptrt.Return{{Doc: "A work item representing the customer request.", Name: "request"}},
			func(ctx workflow.Context, query string, create []*messaging.Revision) (*WorkItem, error) {
				return sd.EnsureRequest(ctx, query, create)
			}),
		"requests": scriptrt.MakeStarFn("Search customer requests in this service desk. JQL is auto-scoped with project = K.",
			[]scriptrt.Param{
				{Doc: "A JQL query.", Name: "jql"},
			},
			[]scriptrt.Return{{Doc: "A list of work items.", Name: "requests"}},
			func(ctx workflow.Context, jql string) ([]*WorkItem, error) {
				return sd.SearchRequests(ctx, jql)
			}),
		"request_type": scriptrt.MakeStarFn("Build a (service desk, request type) scope. Accepts a request type id (int) or name (string). No I/O at construction; Resolve fires lazily on first leaf-method call.",
			[]scriptrt.Param{
				{Doc: "Request type id (int) or name (string).", Name: "name_or_id"},
			},
			[]scriptrt.Return{{Doc: "A RequestTypeScope for the given request type.", Name: "request_type"}},
			func(t *starlark.Thread, nameOrID any) (*RequestTypeScope, error) {
				id, name, err := coerceIDOrName(nameOrID, "request_type")
				if err != nil {
					return nil, err
				}
				return &RequestTypeScope{
					ConnectionName:  sd.ConnectionName,
					ProjectKey:      sd.ProjectKey,
					ServiceDeskID:   sd.ServiceDeskID,
					RequestTypeID:   id,
					RequestTypeName: name,
				}, nil
			},
			scriptrt.AllowDuringValidation()),
	}
}
