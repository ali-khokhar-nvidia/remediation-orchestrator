// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type ConnectionInfo struct {
	BaseURL        string `json:"baseUrl,omitempty"`        // The base URL of the Jira server.
	Version        string `json:"version,omitempty"`        // The version of the Jira server.
	DeploymentType string `json:"deploymentType,omitempty"` // The deployment type of the Jira server.
	BuildNumber    int    `json:"buildNumber,omitempty"`    // The build number of the Jira server.
	BuildDate      string `json:"buildDate,omitempty"`      // The build date of the Jira server.
	ServerTime     string `json:"serverTime,omitempty"`     // The server time of the Jira server.
	ScmInfo        string `json:"scmInfo,omitempty"`        // The SCM information of the Jira server.
	ServerTitle    string `json:"serverTitle,omitempty"`    // The server title of the Jira server.
}

func (ci *ConnectionInfo) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"base_url":        scriptrt.MakeStarValue("The base URL of the Jira server.", ci.BaseURL),
		"version":         scriptrt.MakeStarValue("The version of the Jira server.", ci.Version),
		"deployment_type": scriptrt.MakeStarValue("The deployment type of the Jira server.", ci.DeploymentType),
		"build_number":    scriptrt.MakeStarValue("The build number of the Jira server.", ci.BuildNumber),
		"build_date":      scriptrt.MakeStarValue("The build date of the Jira server.", ci.BuildDate),
		"server_time":     scriptrt.MakeStarValue("The server time of the Jira server.", ci.ServerTime),
		"scm_info":        scriptrt.MakeStarValue("The SCM information of the Jira server.", ci.ScmInfo),
		"server_title":    scriptrt.MakeStarValue("The server title of the Jira server.", ci.ServerTitle),
	}
}

type Connection struct {
	Name        string
	PublicRoles []string

	// session is the script-load session, used by start_workflow_when to
	// register entrypoints. Set only by jira.open(); zero on runtime
	// constructions (workflow callbacks, scope helpers).
	session *scriptrt.Session
}

// coerceID accepts a Starlark id argument as either int or
// string-of-digits and returns the canonical numeric-string form.
// Used by service_desk(id) where the argument is unambiguously an id
// (project keys go via space(), so there's no name/id overlap).
func coerceID(v any, fnName string) (string, error) {
	id, name, err := coerceIDOrName(v, fnName)
	if err != nil {
		return "", err
	}
	if name != "" {
		return "", fmt.Errorf("%s id must be int or string-of-digits, got %q", fnName, name)
	}
	return id, nil
}

// coerceIDOrName accepts a Starlark argument as either int (id) or
// string (name).  Used by work_type / request_type bindings where both
// forms are valid.  Returns (id, "", nil) for int, ("", name, nil) for
// string.  Numeric-only strings are still treated as names; callers
// that want strict id semantics use coerceID.
func coerceIDOrName(v any, fnName string) (id, name string, err error) {
	switch x := v.(type) {
	case int64:
		return fmt.Sprintf("%d", x), "", nil
	case int:
		return fmt.Sprintf("%d", x), "", nil
	case string:
		return "", x, nil
	default:
		return "", "", fmt.Errorf("%s argument must be int (id) or string (name), got %T", fnName, v)
	}
}

// connectionFn is the Starlark fn that scopes expose as their
// .connection() accessor. Returns a name-only Connection at both load
// and workflow time, mirroring jira.open(name).
func connectionFn(connectionName string) scriptrt.StarFn {
	return scriptrt.MakeStarFn("Get the Jira connection backing this scope.",
		nil,
		[]scriptrt.Return{{Name: "connection", Doc: "A Jira connection handle."}},
		func(t *starlark.Thread) (*Connection, error) {
			return &Connection{Name: connectionName}, nil
		},
		scriptrt.AllowDuringValidation(),
	)
}

func (conn *Connection) ServerInfo(ctx workflow.Context) (*ConnectionInfo, error) {
	result, err := conn.executeServerInfo(ctx)
	if err != nil {
		return nil, err
	}
	return &ConnectionInfo{
		BaseURL:        result.Info.BaseURL,
		Version:        result.Info.Version,
		DeploymentType: result.Info.DeploymentType,
		BuildNumber:    result.Info.BuildNumber,
		BuildDate:      result.Info.BuildDate,
		ServerTime:     result.Info.ServerTime,
		ScmInfo:        result.Info.ScmInfo,
		ServerTitle:    result.Info.ServerTitle,
	}, nil
}

// Activity execution methods for Connection

func (conn *Connection) executeServerInfo(ctx workflow.Context) (*serverInfoResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[serverInfoArgs, serverInfoResult](
		ModuleName, ActivityServerInfo, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, serverInfoArgs{Connection: conn}).Get(ctx)
}

func (conn *Connection) executeSearchWorkItem(ctx workflow.Context, jql string) (*searchWorkItemResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[searchWorkItemArgs, searchWorkItemResult](
		ModuleName, ActivitySearch, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, searchWorkItemArgs{Connection: conn, JQL: jql}).Get(ctx)
}

func (conn *Connection) executeGetWorkItem(ctx workflow.Context, keyOrID string) (*searchWorkItemResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[getWorkItemArgs, searchWorkItemResult](
		ModuleName, ActivityGetWorkItem, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, getWorkItemArgs{
		connectionArgs: connectionArgs{Connection: conn},
		KeyOrID:        keyOrID,
	}).Get(ctx)
}

func (conn *Connection) executeGetSpace(ctx workflow.Context, spaceKeyOrID string) (*getSpaceResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[getSpaceArgs, getSpaceResult](
		ModuleName, ActivityGetSpace, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, getSpaceArgs{
		connectionArgs: connectionArgs{Connection: conn},
		SpaceKeyOrID:   spaceKeyOrID,
	}).Get(ctx)
}

func (conn *Connection) Space(ctx workflow.Context, keyOrID string) (*Space, error) {
	result, err := conn.executeGetSpace(ctx, keyOrID)
	if err != nil {
		return nil, err
	}
	return newSpaceFromProject(conn.Name, result.Space), nil
}

func (conn *Connection) ServiceDesk(ctx workflow.Context, sdID string) (*ServiceDesk, error) {
	sd, err := executeSMGetServiceDesk(ctx, conn.Name, sdID)
	if err != nil {
		return nil, err
	}
	return &ServiceDesk{
		ConnectionName: conn.Name,
		ProjectKey:     sd.ProjectKey,
		ServiceDeskID:  sd.ServiceDeskID,
	}, nil
}

func (conn *Connection) Attrs() scriptrt.StarDict {
	attrs := scriptrt.StarDict{
		"name": scriptrt.MakeStarValue("The instance identifier.", conn.Name),
		"info": scriptrt.MakeStarFn("Get server information about this connection.", nil,
			[]scriptrt.Return{
				{Doc: "The server information", Name: "info"},
			}, func(t *starlark.Thread) (*ConnectionInfo, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("workitem must be called within a temporal context")
				}
				return conn.ServerInfo(ctx)
			}),

		"find_user": scriptrt.MakeStarFn("Find the active user with an email address. User fields such as the assignee take the user's account_id on Jira Cloud and name on Server and Data Center; Jira ignores an email address there. Fails when no active user, or more than one, has the address.",
			[]scriptrt.Param{
				{Doc: "The user's email address.", Name: "email"},
			},
			[]scriptrt.Return{
				{Doc: "The user.", Name: "user"},
			}, func(ctx workflow.Context, email string) (*User, error) {
				return conn.FindUser(ctx, email)
			}),

		"workitem": scriptrt.MakeStarFn("Get a work item and optionally create it if it doesn't exist.",
			[]scriptrt.Param{
				{Doc: "A work item key or ID or a JQL query used to find a single work item. If the empty string is provided, then the work item must be created.", Name: "query"},
				{Doc: "The revisions to use when creating the work item if it is not found.", Name: "create", Optional: true, Default: []*messaging.Revision{}},
			},
			[]scriptrt.Return{
				{Doc: "A work item", Name: "workitem"},
			}, func(t *starlark.Thread, query string, create []*messaging.Revision) (*WorkItem, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("workitem must be called within a temporal context")
				}
				return conn.EnsureWorkItem(ctx, query, create)
			}),

		"workitems": scriptrt.MakeStarFn("Search for work items using a JQL query.",
			[]scriptrt.Param{
				{Doc: "A JQL query to find work items.", Name: "jql"},
			},
			[]scriptrt.Return{
				{Doc: "A list of work items matching the query", Name: "workitems"},
			}, func(t *starlark.Thread, jql string) ([]*WorkItem, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("workitems must be called within a temporal context")
				}
				return conn.SearchWorkItems(ctx, jql)
			}),

		"space": scriptrt.MakeStarFn("Get a project handle by key. At workflow time, looks up the project to confirm it exists. At load time, returns a sparse handle (project key only); the API call happens lazily when a leaf method first needs metadata. Space exposes the standard issue API — for JSM service-desk operations (creating customer requests with proper request-type routing), use service_desk(sd_id).",
			[]scriptrt.Param{
				{Doc: "Project key (alphanumeric, e.g. \"DEMO\").", Name: "key"},
			},
			[]scriptrt.Return{
				{Doc: "A Space handle.", Name: "space"},
			}, func(t *starlark.Thread, key string) (*Space, error) {
				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return conn.Space(ctx, key)
				}
				return &Space{
					ConnectionName: conn.Name,
					ProjectKey:     key,
				}, nil
			},
			scriptrt.AllowDuringValidation()),

		"assets": scriptrt.MakeStarFn("Get an Atlassian Assets workspace scope.",
			[]scriptrt.Param{
				{Doc: "The Assets workspace ID.", Name: "workspace_id"},
			},
			[]scriptrt.Return{
				{Doc: "An AssetsWorkspace handle.", Name: "workspace"},
			}, func(t *starlark.Thread, workspaceID string) (*AssetsWorkspace, error) {
				return &AssetsWorkspace{ConnectionName: conn.Name, WorkspaceID: workspaceID}, nil
			},
			scriptrt.AllowDuringValidation()),

		"service_desk": scriptrt.MakeStarFn("Get a JSM service desk handle. Entry point for SM-portal operations (creating customer requests, looking up by request type). For non-JSM projects, use space() instead.",
			[]scriptrt.Param{
				{Doc: "The service desk id. Accepts int or string-of-digits.", Name: "id"},
			},
			[]scriptrt.Return{
				{Doc: "A ServiceDesk handle.", Name: "service_desk"},
			}, func(t *starlark.Thread, id any) (*ServiceDesk, error) {
				sdID, err := coerceID(id, "service_desk")
				if err != nil {
					return nil, err
				}
				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					return conn.ServiceDesk(ctx, sdID)
				}
				return &ServiceDesk{
					ConnectionName: conn.Name,
					ServiceDeskID:  sdID,
				}, nil
			},
			scriptrt.AllowDuringValidation()),
	}
	attrs["start_workflow_when"] = scriptrt.MakeStarFn(
		"Schedule a callback for each work item that matches a JQL query. The query runs against this connection's Jira instance unmodified — write the full JQL including any project / issue-type / request-type clauses you need.",
		[]scriptrt.Param{
			{Name: "callback_name", Doc: "The name of the callback to register."},
			{Name: "workflow", Doc: "The workflow to launch when a work item matches the query."},
			{Name: "query", Doc: "The JQL query to check. Passed through verbatim."},
		},
		[]scriptrt.Return{},
		func(t *starlark.Thread, callbackName string, wf *workflows.Workflow, query string) error {
			if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
				return fmt.Errorf("cannot call start_workflow_when from a temporal workflow")
			}
			if conn.session == nil {
				return fmt.Errorf("start_workflow_when requires a script-load session")
			}
			return core.RegisterEntrypoint(conn.session, wf.Spec, callbackName, scriptrt.EntrypointTypeOnJiraRequestQuery, nil, map[string]any{
				"opts": startWorkflowWhenOpts{
					ConnectionName: conn.Name,
					Query:          query,
				},
			})
		},
		scriptrt.AllowDuringValidation(),
	)
	return attrs
}

const ensureWorkItemByKeyVersion = "jira-ensure-workitem-by-key"

func (conn *Connection) EnsureWorkItem(ctx workflow.Context, query string, create []*messaging.Revision) (*WorkItem, error) {
	key := strings.TrimSpace(query)
	query = ensureJQL(query)
	if query != "" {
		var result *searchWorkItemResult
		var err error
		// A bare key is read directly on new workflows because Jira's search
		// index can miss an existing issue, even one it has returned before.
		// Workflows that searched for a key before this version keep
		// searching so their event histories stay deterministic.
		if query != key && workflow.GetVersion(ctx, ensureWorkItemByKeyVersion, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			result, err = conn.executeGetWorkItem(ctx, key)
		} else {
			result, err = conn.executeSearchWorkItem(ctx, query)
		}
		if err != nil {
			if !isNotFoundErr(err) || create == nil {
				return nil, err
			}
		}
		if err == nil {
			result.WorkItem.PublicRoles = conn.PublicRoles
			return result.WorkItem, nil
		}
	}
	if create != nil {
		wi, err := createWorkItem(ctx, conn.Name, create)
		if err != nil {
			return nil, err
		}
		wi.PublicRoles = conn.PublicRoles
		return wi, nil
	}
	return nil, fmt.Errorf("insufficient information to ensure a workitem")
}

// SearchWorkItems finds all work items matching a JQL query
func (conn *Connection) SearchWorkItems(ctx workflow.Context, jql string) ([]*WorkItem, error) {
	if jql == "" {
		return nil, fmt.Errorf("JQL query cannot be empty")
	}

	result, err := executeSearchWorkItems(ctx, conn, jql)
	if err != nil {
		return nil, err
	}

	for _, wi := range result.WorkItems {
		wi.PublicRoles = conn.PublicRoles
	}
	return result.WorkItems, nil
}
