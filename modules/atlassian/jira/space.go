// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Space is a Jira project handle. Exposes the standard issue API:
// workitem, workitems, work_type, info. Works for any project type
// (software, business, service_desk). JSM-specific portal operations
// (request/requests/request_type) live on *ServiceDesk, reached via
// conn.service_desk(sd_id).
type Space struct {
	ConnectionName string
	ProjectKey     string
}

func (s *Space) EnsureWorkItem(ctx workflow.Context, query string, create []*messaging.Revision) (*WorkItem, error) {
	scoped := ensureJQL(query)
	if scoped != "" {
		scoped = fmt.Sprintf("project = %s AND (%s)", s.ProjectKey, scoped)
	}
	conn := &Connection{Name: s.ConnectionName}
	return conn.EnsureWorkItem(ctx, scoped, prependRevisions(create,
		messaging.Field("project", messaging.SetContent(messaging.FormatText, s.ProjectKey)),
	))
}

func (s *Space) SearchWorkItems(ctx workflow.Context, jql string) ([]*WorkItem, error) {
	conn := &Connection{Name: s.ConnectionName}
	return conn.SearchWorkItems(ctx, scopedJQL(fmt.Sprintf("project = %s", s.ProjectKey), jql))
}

// Info fetches project metadata. On JSM projects, SpaceInfo.ServiceDeskID
// is filled too so a caller that wants to navigate to *ServiceDesk has
// what they need.
func (s *Space) Info(ctx workflow.Context) (*SpaceInfo, error) {
	return fetchSpaceInfo(ctx, s.ConnectionName, s.ProjectKey)
}

func (s *Space) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"connection": connectionFn(s.ConnectionName),
		"key":        scriptrt.MakeStarValue("The project key.", s.ProjectKey),
		"info": scriptrt.MakeStarFn("Fetch project metadata (id, name, description, type, service_desk_id).",
			nil,
			[]scriptrt.Return{{Name: "info", Doc: "A SpaceInfo with the project's descriptive metadata."}},
			func(ctx workflow.Context) (*SpaceInfo, error) {
				return s.Info(ctx)
			}),
		"workitem": scriptrt.MakeStarFn("Find (or create) a work item in this project. JQL queries are auto-scoped with project = K; bare keys/ids pass through. Create goes through the standard issue API.",
			[]scriptrt.Param{
				{Doc: "A work item key/id or JQL expression matching a single work item in this project.", Name: "query"},
				{Doc: "Revisions to use when creating the work item if the query finds none. The project field is added automatically.", Name: "create", Optional: true, Default: ([]*messaging.Revision)(nil)},
			},
			[]scriptrt.Return{{Doc: "A work item.", Name: "workitem"}},
			func(ctx workflow.Context, query string, create []*messaging.Revision) (*WorkItem, error) {
				return s.EnsureWorkItem(ctx, query, create)
			}),
		"workitems": scriptrt.MakeStarFn("Search work items in this project. JQL is auto-scoped with project = K.",
			[]scriptrt.Param{
				{Doc: "A JQL query to find work items in this project.", Name: "jql"},
			},
			[]scriptrt.Return{{Doc: "A list of work items matching the query within this project.", Name: "workitems"}},
			func(ctx workflow.Context, jql string) ([]*WorkItem, error) {
				return s.SearchWorkItems(ctx, jql)
			}),
		"work_type": scriptrt.MakeStarFn("Build a (project, issue type) scope. Accepts an issue type id (int) or name (string). No I/O at construction; Resolve fires lazily on first leaf-method call.",
			[]scriptrt.Param{
				{Doc: "Issue type id (int) or name (string).", Name: "name_or_id"},
			},
			[]scriptrt.Return{{Doc: "A WorkTypeScope for the given issue type.", Name: "work_type"}},
			func(t *starlark.Thread, nameOrID any) (*WorkTypeScope, error) {
				id, name, err := coerceIDOrName(nameOrID, "work_type")
				if err != nil {
					return nil, err
				}
				return &WorkTypeScope{
					ConnectionName: s.ConnectionName,
					ProjectKey:     s.ProjectKey,
					IssueTypeID:    id,
					IssueTypeName:  name,
				}, nil
			},
			scriptrt.AllowDuringValidation()),
	}
}

// prependRevisions adds the given revs to the front of create when
// create is non-nil. nil-in nil-out so the empty-query/no-create
// signal is preserved across scope-level routing-field stamping.
func prependRevisions(create []*messaging.Revision, prepend ...*messaging.Revision) []*messaging.Revision {
	if create == nil {
		return nil
	}
	return append(prepend, create...)
}

// scopedJQL wraps a user-supplied JQL fragment with a fixed prefix.
// Empty jql passes through so Connection.SearchWorkItems can reject it.
func scopedJQL(prefix, jql string) string {
	if jql == "" {
		return ""
	}
	return fmt.Sprintf("%s AND (%s)", prefix, jql)
}

// ensureJQL canonicalizes a user-supplied query: empty/whitespace becomes
// "", a bare key/id becomes `issue = X`, and JQL passes through. Shared
// with Connection.EnsureWorkItem so wrapping callers and the direct
// path can't drift on what counts as a key vs JQL.
//
// Key format per https://confluence.atlassian.com/adminjiraserver/changing-the-project-key-format-938847081.html
func ensureJQL(query string) string {
	q := strings.TrimSpace(query)
	if q == "" {
		return ""
	}
	isJQL := strings.ContainsFunc(q, func(r rune) bool {
		return !unicode.IsDigit(r) && !unicode.IsUpper(r) && r != '_' && r != '-'
	})
	if !isJQL {
		return fmt.Sprintf("issue = %s", q)
	}
	return q
}

func newSpaceFromProject(connectionName string, p *models.ProjectScheme) *Space {
	return &Space{
		ConnectionName: connectionName,
		ProjectKey:     p.Key,
	}
}
