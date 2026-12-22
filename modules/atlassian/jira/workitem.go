// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/patterns"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type WorkItem struct {
	ConnectionName string
	Key            string
	ID             string
	Self           string
	ProjectTypeKey string
	PublicRoles    []string
}

type workItemJSON struct {
	ConnectionName string   `json:"connection_name,omitempty"`
	Key            string   `json:"key,omitempty"`
	ID             string   `json:"id,omitempty"`
	Self           string   `json:"self,omitempty"`
	ProjectTypeKey string   `json:"project_type_key,omitempty"`
	PublicRoles    []string `json:"public_roles,omitempty"`
}

func (wi *WorkItem) MarshalJSON() ([]byte, error) {
	return json.Marshal(workItemJSON{
		ConnectionName: wi.ConnectionName,
		Key:            wi.Key,
		ID:             wi.ID,
		Self:           wi.Self,
		ProjectTypeKey: wi.ProjectTypeKey,
		PublicRoles:    wi.PublicRoles,
	})
}

func (wi *WorkItem) UnmarshalJSON(data []byte) error {
	var w workItemJSON
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	wi.ConnectionName = w.ConnectionName
	wi.Key = w.Key
	wi.ID = w.ID
	wi.Self = w.Self
	wi.ProjectTypeKey = w.ProjectTypeKey
	wi.PublicRoles = w.PublicRoles
	return nil
}

// browseURL returns the human-facing URL for this work item, derived from the
// REST self URL. Empty if Self isn't a parseable absolute URL.
func (wi *WorkItem) browseURL() string {
	if wi.Self == "" || wi.Key == "" {
		return ""
	}
	u, err := url.Parse(wi.Self)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return fmt.Sprintf("%s://%s/browse/%s", u.Scheme, u.Host, wi.Key)
}

// parseCommentSelfURL pulls the host, issue key-or-id, and comment id from a
// Jira comment Self URL. The expected shape is:
//
//	<scheme>://<host>/rest/api/<version>/issue/<key-or-id>/comment/<comment-id>
//
// Returns ok=false on any deviation (parse failure, missing host, wrong path
// shape, empty key/id segments). Conservative on purpose: a hand-built
// revision with a non-canonical URL declines to enrich rather than guess.
func parseCommentSelfURL(rawURL string) (host, issueKeyOrID, commentID string, ok bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "", "", "", false
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 7 {
		return "", "", "", false
	}
	if parts[0] != "rest" || parts[1] != "api" || parts[3] != "issue" || parts[5] != "comment" {
		return "", "", "", false
	}
	if parts[4] == "" || parts[6] == "" {
		return "", "", "", false
	}
	return u.Host, parts[4], parts[6], true
}

// commentEnrichable answers "is this rev a comment on this wi that we can
// look up by ID?" — used to filter the input to read_comment_properties.
// Returns the comment id when enrichable; "" otherwise.
func (wi *WorkItem) commentEnrichable(rev *messaging.Revision) string {
	if rev.Element() != messaging.ElementComment {
		return ""
	}
	var itemHint string
	if !rev.Header(MetadataKeyItemHint, &itemHint) || itemHint == "" {
		return ""
	}
	host, issueKeyOrID, commentID, ok := parseCommentSelfURL(itemHint)
	if !ok {
		return ""
	}
	wiHost := ""
	if u, err := url.Parse(wi.Self); err == nil {
		wiHost = u.Host
	}
	if host != wiHost {
		return ""
	}
	// Hand-built revs may use the issue key, the issue ID, or whichever the
	// caller had handy — accept either form.
	if issueKeyOrID != wi.Key && issueKeyOrID != wi.ID {
		return ""
	}
	return commentID
}

// projectKey derives the project component from wi.Key (DEMO-335 -> DEMO).
// The standard Jira key format is documented at
// https://confluence.atlassian.com/adminjiraserver/changing-the-project-key-format-938847081.html
func (wi *WorkItem) projectKey() string {
	if i := strings.IndexByte(wi.Key, '-'); i > 0 {
		return wi.Key[:i]
	}
	return ""
}

// Space returns this work item's project as a *Space.  Cheap: just
// the project key, no I/O.  Caller can fetch metadata via .info().
func (wi *WorkItem) Space(ctx workflow.Context) (*Space, error) {
	return &Space{
		ConnectionName: wi.ConnectionName,
		ProjectKey:     wi.projectKey(),
	}, nil
}

// WorkType resolves this work item's issue type into a WorkTypeScope.
// Only meaningful on non-JSM projects; JSM callers should use RequestType.
func (wi *WorkItem) WorkType(ctx workflow.Context) (*WorkTypeScope, error) {
	result, err := wi.executeWorkItemGet(ctx, []string{"issuetype"}, nil)
	if err != nil {
		return nil, err
	}
	it, err := atlassian.CoerceViaJSONTo[*models.IssueTypeScheme](result.FieldMap.Fields["issuetype"])
	if err != nil {
		return nil, fmt.Errorf("could not extract issue type for %s: %w", wi.Key, err)
	}
	if it == nil {
		return nil, fmt.Errorf("%s has no issue type", wi.Key)
	}
	return &WorkTypeScope{
		ConnectionName: wi.ConnectionName,
		ProjectKey:     wi.projectKey(),
		IssueTypeID:    it.ID,
	}, nil
}

// RequestType resolves this work item's customer-request type into a
// RequestTypeScope. Only meaningful on JSM projects.
func (wi *WorkItem) RequestType(ctx workflow.Context) (*RequestTypeScope, error) {
	result, err := executeSMGetCustomerRequest(ctx, wi.ConnectionName, wi.Key)
	if err != nil {
		return nil, err
	}
	return &RequestTypeScope{
		ConnectionName: wi.ConnectionName,
		ProjectKey:     wi.projectKey(),
		ServiceDeskID:  result.ServiceDeskID,
		RequestTypeID:  result.RequestTypeID,
	}, nil
}

// StatusHistory returns the statuses the request has had, oldest first like Read, so
// FieldValue on the result gives the current one. The names are the customer-facing
// ones, which a request type can rename. Only meaningful on JSM projects.
func (wi *WorkItem) StatusHistory(ctx workflow.Context) ([]*messaging.Revision, error) {
	statuses, err := getSMStatusHistory(ctx, wi.ConnectionName, wi.Key)
	if err != nil {
		return nil, err
	}
	revisions := make([]*messaging.Revision, 0, len(statuses))
	for _, status := range slices.Backward(statuses) {
		if status.Status == "" {
			continue
		}
		revisions = append(revisions, Transition(status.Status,
			messaging.SetContent(messaging.FormatToken, status.Status),
			messaging.SetHeader(MetadataKeyFieldID, "status"),
			messaging.Timestamp(status.StatusDate),
		))
	}
	return revisions, nil
}

func (wi *WorkItem) Attrs() scriptrt.StarDict {
	attrs := scriptrt.StarDict{
		"key":        scriptrt.MakeStarValue("The work item key.", wi.Key),
		"id":         scriptrt.MakeStarValue("The work item id.", wi.ID),
		"url":        scriptrt.MakeStarValue("The REST URL of the work item.", wi.Self),
		"browse_url": scriptrt.MakeStarValue("The human-facing browse URL of the work item.", wi.browseURL()),
		"space": scriptrt.MakeStarFn("Get this work item's project as a Space handle. Returns immediately (just the project key); call .info() to fetch project metadata.",
			nil,
			[]scriptrt.Return{{Name: "space", Doc: "A Space handle for this work item's project."}},
			func(ctx workflow.Context) (*Space, error) {
				return wi.Space(ctx)
			}),
		"connection": scriptrt.MakeStarFn("Get the connection used to access this work item.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "connection", Doc: "The connection for this work item."},
			}, func(t *starlark.Thread) (*Connection, error) {
				return &Connection{Name: wi.ConnectionName}, nil
			}),
		"read": scriptrt.MakeStarFn("Get the changes to the work item.",
			[]scriptrt.Param{
				{Name: "fields", Doc: "The list of fields to read, by ID or display name. When omitted, only status and summary are read. Pass ['*all'] to read every field. Comments are read only when 'comment' is named. Precede names with '-' to exclude them; exclusions on their own apply to the default, so ['-summary'] reads status only, and ['*all', '-comment'] reads everything but comments. ['-*all'] reads no fields, which is useful when only properties are needed.", Optional: true, Default: ([]string)(nil)},
				{Name: "properties", Doc: "The list of properties to get changes for. Use '*all' to indicate all fields. Precede names with '-' to exclude them. By default, no properties are included.", Optional: true, Default: []string{}},
				{Name: "private_comments", Doc: "True to include comments that are marked private (internal in Jira SM).", Optional: true, Default: false},
				{Name: "public_roles", Doc: "Overrides the public_roles set on the connection for this read. Role or group names that are allowed past the visibility filter. A comment whose visibility is restricted to one of these roles/groups is included as if it were public. Comments with no visibility restriction are public regardless of this setting; the legacy \"All Users\" sentinel is now a no-op.", Optional: true, Default: ([]string)(nil)},
				{Name: "since", Doc: "The time before which changes will be ignored.", Optional: true, Default: time.Time{}},
				{Name: "fail_fast", Doc: "stop immediately instead of waiting to collect all errors.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{
					Name: "revisions", Doc: "The list of revisions representing the changes done to the work item.",
				},
			}, func(ctx workflow.Context, fields []string, properties []string, privateComments bool, publicRoles []string, since time.Time, failFast bool) ([]*messaging.Revision, error) {
				roles := wi.PublicRoles
				if publicRoles != nil {
					roles = publicRoles
				}
				return wi.Read(ctx,
					WithFieldParticipation(starlarkReadFields(ctx, fields)),
					WithPropertyParticipation(properties),
					SetPrivateComments(privateComments),
					WithPublicRoles(roles),
					SetSince(since),
					SetFailFast(failFast),
				)
			}),
		"write": scriptrt.MakeStarFn("update", []scriptrt.Param{
			{Name: "revisions", Doc: "The list of revisions representing the changes done to the work item."},
			{Name: "fields", Doc: "Filters which revisions are written, by field ID or display name. By default revisions for every field are written. Use '*all' to indicate all fields. Precede names with '-' to exclude them. Only the fields the revisions touch are fetched from Jira, whatever this list contains.", Optional: true, Default: []string{"*all"}},
			{Name: "properties", Doc: "The list of properties to get changes for. Use '*all' to indicate all fields. Precede names with '-' to exclude them. By default, no properties are included.", Optional: true, Default: []string{}},
			{Name: "private_comments", Doc: "True to include comments that are marked private (internal in Jira SM).", Optional: true, Default: false},
			{Name: "public_roles", Doc: "Overrides the public_roles set on the connection for this write. Role or group names that are allowed past the visibility filter. A comment whose visibility is restricted to one of these roles/groups is written; comments restricted to a role/group not on the list are silently skipped, mirroring the read-side filter. private_comments=True bypasses this entirely.", Optional: true, Default: ([]string)(nil)},
			{Name: "fail_fast", Doc: "stop immediately instead of waiting to collect all errors.", Optional: true, Default: false},
		}, []scriptrt.Return{}, func(ctx workflow.Context, revisions []*messaging.Revision, fields []string, properties []string, privateComments bool, publicRoles []string, failFast bool) error {
			roles := wi.PublicRoles
			if publicRoles != nil {
				roles = publicRoles
			}
			return wi.Write(ctx, revisions,
				WithFieldParticipation(fields),
				WithPropertyParticipation(properties),
				SetPrivateComments(privateComments),
				WithPublicRoles(roles),
				SetFailFast(failFast),
			)
		}),
		"case_jql": scriptrt.MakeStarFn("Create an event source that fires when the work item matches the given JQL. Use with patterns.select() to wait for Jira transitions.",
			[]scriptrt.Param{
				{Name: "jql", Doc: "A JQL condition that the work item must match, e.g. \"status = 'READY_FOR_REVIEW'\", \"status = 'TRIAGE'\", or any valid JQL that applies to a single issue."},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "An event source suitable for use as a key in patterns.select() cases."},
			}, func(t *starlark.Thread, jql string) (*WorkItemCaseJQLEventSource, error) {
				return &WorkItemCaseJQLEventSource{
					workItem: wi,
					jql:      strings.TrimSpace(jql),
				}, nil
			}),
		"read_comment_properties": scriptrt.MakeStarFn("Read comment properties for the given revisions via a single bulk request scoped to this work item, and return revisions augmented with the properties. Pass-through for non-comment revisions, for comment revisions without jira.item_hint, and for comment revisions whose Self URL does not point at this work item.",
			[]scriptrt.Param{
				{Name: "revs", Doc: "A list of revisions returned by wi.read on this work item."},
			},
			[]scriptrt.Return{
				{Name: "revs", Doc: "A list of the same length and order as the input. Comment revisions enrichable on this work item carry a jira.comment_properties header when properties are present; everything else passes through unchanged."},
			},
			func(ctx workflow.Context, revs []*messaging.Revision) ([]*messaging.Revision, error) {
				return wi.ReadCommentProperties(ctx, revs)
			}),
	}
	// Polymorphic dispatch on projectTypeKey — JSM wis expose request_type,
	// software/business wis expose work_type. Avoids the confusion of
	// request_type().request(K).work_type().workitem(K) on the same ticket.
	if wi.ProjectTypeKey == "service_desk" {
		attrs["request_type"] = scriptrt.MakeStarFn("Resolve this work item's customer-request type into a RequestTypeScope.",
			nil,
			[]scriptrt.Return{{Name: "request_type", Doc: "The RequestTypeScope for this work item."}},
			func(ctx workflow.Context) (*RequestTypeScope, error) {
				return wi.RequestType(ctx)
			})
		attrs["status_history"] = scriptrt.MakeStarFn("Get the statuses this request has had, as customers see them. Use it to find a decision that was made before the request was closed. A request type can rename statuses, so the names can differ from those wi.read returns.",
			nil,
			[]scriptrt.Return{{Name: "revisions", Doc: "One status revision per change, oldest first. The name is in content[\"text/plain\"] and the date in the TIMESTAMP header."}},
			func(ctx workflow.Context) ([]*messaging.Revision, error) {
				return wi.StatusHistory(ctx)
			})
	} else {
		attrs["work_type"] = scriptrt.MakeStarFn("Resolve this work item's issue type into a WorkTypeScope.",
			nil,
			[]scriptrt.Return{{Name: "work_type", Doc: "The WorkTypeScope for this work item."}},
			func(ctx workflow.Context) (*WorkTypeScope, error) {
				return wi.WorkType(ctx)
			})
	}
	return attrs
}

// ReadCommentProperties enriches comment revisions with their Jira comment
// properties via a single bulk request scoped to this work item.
// Pass-through for non-comment revs, comment revs without jira.item_hint,
// and comment revs whose Self URL does not point at this work item.
func (wi *WorkItem) ReadCommentProperties(ctx workflow.Context, revs []*messaging.Revision) ([]*messaging.Revision, error) {
	commentIDs := make([]string, 0, len(revs))
	idByIndex := make(map[int]string, len(revs))
	for i, rev := range revs {
		if id := wi.commentEnrichable(rev); id != "" {
			commentIDs = append(commentIDs, id)
			idByIndex[i] = id
		}
	}
	if len(commentIDs) == 0 {
		return revs, nil
	}

	comments, err := getCommentsByIDs(ctx, wi, commentIDs, []string{"properties"})
	if err != nil {
		return nil, err
	}

	// Permission drops and deletions silently skip comments — the response may be shorter than the request, so we reconcile by ID.
	props := make(map[string]map[string]any, len(comments))
	for _, c := range comments {
		if c == nil || c.ID == "" || len(c.Properties) == 0 {
			continue
		}
		dict := make(map[string]any, len(c.Properties))
		for _, p := range c.Properties {
			if p == nil {
				continue
			}
			dict[p.Key] = p.Value
		}
		if len(dict) > 0 {
			props[c.ID] = dict
		}
	}

	out := make([]*messaging.Revision, len(revs))
	for i, rev := range revs {
		id, enrichable := idByIndex[i]
		if !enrichable {
			out[i] = rev
			continue
		}
		dict, found := props[id]
		if !found {
			out[i] = rev
			continue
		}
		enriched, err := rev.With(messaging.SetHeader(MetadataKeyCommentProperties, dict))
		if err != nil {
			return nil, err
		}
		out[i] = enriched
	}
	return out, nil
}

// WorkItemCaseJQLEventSource is an event source that fires when a Jira work item
// matches the configured JQL. It implements patterns.EventSourceProvider
// for use with patterns.select().
type WorkItemCaseJQLEventSource struct {
	workItem      *WorkItem
	jql           string
	receivedValue string
}

// SourceEvents implements patterns.EventSourceProvider. It registers a signal
// channel with the sink that will receive when the WorkItemCaseJQLPoller detects
// the work item matches the configured JQL.
func (s *WorkItemCaseJQLEventSource) SourceEvents(ctx workflow.Context, precursor *patterns.Precursor, sink *patterns.EventSink) {
	result, err := executeCreateWorkItemCaseJQLSignal(ctx, map[string]any{
		"connection_name": s.workItem.ConnectionName,
		"work_item_key":   s.workItem.Key,
		"work_item_id":    s.workItem.ID,
		"jql":             s.jql,
	})
	if err != nil {
		// TODO: panic doesn't seem right here. but since we can't return errors, need to look into what options are availabe in either passing these up through the sink vs updating the SourceEvents interface to return an error
		panic(fmt.Sprintf("failed to register work item case signal: %v", err))
	}
	if result == nil {
		// TODO: panic doesn't seem right here. but since we can't return errors, need to look into what options are availabe in either passing these up through the sink vs updating the SourceEvents interface to return an error
		panic("failed to register work item case signal: nil result")
	}
	signalName := result.SignalName

	sink.AddCleanup(func(ctx workflow.Context) {
		_, _ = executeRemoveWorkItemCaseJQLSignal(ctx, signalName)
	})

	sink.AddReceive(ctx, workflow.GetSignalChannel(ctx, signalName), func(c workflow.ReceiveChannel, more bool) {
		var payload string
		c.Receive(ctx, &payload)
		s.receivedValue = payload
	})
}

func (s *WorkItemCaseJQLEventSource) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"jql": scriptrt.MakeStarValue("The JQL condition this case waits for.", s.jql),
		"value": scriptrt.MakeStarFn("The value received when this case was selected (the JQL that matched).",
			nil,
			[]scriptrt.Return{
				{Name: "value", Doc: "The JQL that matched, or the payload sent with the signal."},
			},
			func(t *starlark.Thread) (string, error) {
				return s.receivedValue, nil
			}),
	}
}

func (s *WorkItemCaseJQLEventSource) Hash() (uint32, error) {
	return starlark.String(fmt.Sprintf("%T:%s:%s:%s", s, s.workItem.ConnectionName, s.workItem.Key, s.jql)).Hash()
}

// Activity execution methods for WorkItem

func (wi *WorkItem) executeWorkItemGet(ctx workflow.Context, fields, properties []string) (*workItemGetResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemGetArgs, workItemGetResult](
		ModuleName, ActivityWorkItemFieldMap, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemGetArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		Fields:     fields,
		Properties: properties,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemEdit(ctx workflow.Context, update *workItemUpdates) (*workItemEditResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemEditArgs, workItemEditResult](
		ModuleName, ActivityWorkItemUpdate, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemEditArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		Update: update,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemAttach(ctx workflow.Context, file *scriptrt.File) (*workItemAttachResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemAttachArgs, workItemAttachResult](
		ModuleName, ActivityWorkItemAttach, nil, temporalutil.DefaultSlowTimeout)
	return fn(ctx, workItemAttachArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		File: file,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemCommentPage(ctx workflow.Context, startAt, pageSize int) (*workItemCommentPageResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemCommentPageArgs, workItemCommentPageResult](
		ModuleName, ActivityWorkItemCommentPage, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemCommentPageArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		StartAt:  startAt,
		PageSize: pageSize,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemCommentAdd(ctx workflow.Context, comment any, expand []string) (*workItemCommentAddResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemCommentAddArgs, workItemCommentAddResult](
		ModuleName, ActivityWorkItemCommentAdd, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemCommentAddArgs{
		Connection:   &Connection{Name: wi.ConnectionName},
		IssueKeyOrID: wi.Key,
		Comment:      comment,
		Expand:       expand,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemCommentEdit(ctx workflow.Context, commentID string, comment any, expand []string) (*workItemCommentEditResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemCommentEditArgs, workItemCommentEditResult](
		ModuleName, ActivityWorkItemCommentEdit, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemCommentEditArgs{
		Connection:   &Connection{Name: wi.ConnectionName},
		IssueKeyOrID: wi.Key,
		CommentID:    commentID,
		Comment:      comment,
		Expand:       expand,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemCommentList(ctx workflow.Context, commentIDs, expand []string, startAt int) (*workItemCommentListResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemCommentListArgs, workItemCommentListResult](
		ModuleName, ActivityWorkItemCommentList, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemCommentListArgs{
		Connection:   &Connection{Name: wi.ConnectionName},
		IssueKeyOrID: wi.Key,
		CommentIDs:   commentIDs,
		Expand:       expand,
		StartAt:      startAt,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemChangeLog(ctx workflow.Context, startAt, pageSize int) (*workItemChangeLogResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemChangeLogArgs, workItemChangeLogResult](
		ModuleName, ActivityWorkItemChangeLog, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemChangeLogArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		StartAt:  startAt,
		PageSize: pageSize,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemProperties(ctx workflow.Context, since time.Time, participation []string) (*workItemPropertiesResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemPropertiesArgs, workItemPropertiesResult](
		ModuleName, ActivityWorkItemProperties, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemPropertiesArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		Since:         since,
		Participation: participation,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemSetProperty(ctx workflow.Context, key string, value interface{}) (*workItemSetpropertyResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemSetPropertyArgs, workItemSetpropertyResult](
		ModuleName, ActivityWorkItemSetProperty, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemSetPropertyArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		Key:   key,
		Value: value,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemRemoteLinkGet(ctx workflow.Context, remoteLinkID string) (*workItemRemoteLinkGetResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemRemoteLinkGetArgs, workItemRemoteLinkGetResult](
		ModuleName, ActivityWorkItemGetRemoteLink, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemRemoteLinkGetArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		RemoteLinkID: remoteLinkID,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemRemoteLinkUpdate(ctx workflow.Context, remoteLink *models.RemoteLinkScheme) (*workItemRemoteLinkUpdateResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemRemoteLinkUpdateArgs, workItemRemoteLinkUpdateResult](
		ModuleName, ActivityWorkItemRemoteLinkUpdate, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemRemoteLinkUpdateArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		RemoteLink: remoteLink,
	}).Get(ctx)
}

func (wi *WorkItem) executeWorkItemTransition(ctx workflow.Context, transition *models.IssueTransitionScheme) (*workItemTransitionResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemTransitionArgs, workItemTransitionResult](
		ModuleName, ActivityWorkItemTransition, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemTransitionArgs{
		workItemArgs: workItemArgs{
			Connection: &Connection{Name: wi.ConnectionName},
			WorkItem:   wi,
		},
		Transition: transition,
	}).Get(ctx)
}
