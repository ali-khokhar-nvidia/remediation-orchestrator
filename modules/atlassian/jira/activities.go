// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/sync/errgroup"
	"jaytaylor.com/html2text"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// isNotFoundErr returns true if err is a Temporal ApplicationError with type
// "not found". This is the deserialized form of the NonRetryableApplicationError
// returned by the search activity when a JQL query matches zero issues.
// errors.Is(err, models.ErrNotFound) does not work here because the original
// sentinel is lost during Temporal's protobuf serialization round-trip.
func isNotFoundErr(err error) bool {
	var appErr *temporal.ApplicationError
	return errors.As(err, &appErr) && appErr.Type() == "not found"
}

// Activity name constants
const (
	ActivityCreateWorkItem           = "create_workitem"
	ActivityGetCreateMeta            = "get_create_meta"
	ActivityGetIssueType             = "get_issue_type"
	ActivityGetSpace                 = "get_space"
	ActivityGetWorkItem              = "get_workitem"
	ActivitySearch                   = "search"
	ActivitySearchMultiple           = "search_multiple"
	ActivityServerInfo               = "serverinfo"
	ActivityTransitionGraph          = "transition_graph"
	ActivityUserFindByEmail          = "user.find_by_email"
	ActivityWorkItemAttach           = "workitem.attach"
	ActivityWorkItemChangeLog        = "workitem.changelog"
	ActivityWorkItemCommentAdd       = "workitem.comment_add"
	ActivityWorkItemCommentList      = "workitem.comment_list"
	ActivityWorkItemCommentEdit      = "workitem.comment_edit"
	ActivityWorkItemCommentPage      = "workitem.comment_page"
	ActivityWorkItemUpdate           = "workitem.update"
	ActivityWorkItemFieldMap         = "workitem.fieldmap"
	ActivityWorkItemProperties       = "workitem.properties"
	ActivityWorkItemGetRemoteLink    = "workitem.get_remotelink"
	ActivityWorkItemRemoteLinkUpdate = "workitem.remotelink.update"
	ActivityWorkItemSetProperty      = "workitem.set_property"
	ActivityWorkItemTransition       = "workitem.transition"
	ActivityHtmlToText               = "html_to_text"
	ActivityMediaID                  = "media.id"
	ActivityWorkItemCaseJQLMatch     = "workitem.case_jql_match"
)

// Package-level execute* helper functions for calling activities from workflows
// These provide a clean interface for workflow code to call activities

// Poller signal activity helpers
func executeCreateWorkItemCaseJQLSignal(ctx workflow.Context, metadata map[string]any) (*signalstore.CreateSignalResult, error) {
	return signalstore.NewCreateSignalActivityFunc(ModuleName, workItemCaseJQLSignalKind)(ctx, signalstore.CreatePollerSignalArgs{Metadata: metadata}).Get(ctx)
}

func executeRemoveWorkItemCaseJQLSignal(ctx workflow.Context, signalName string) (*signalstore.RemoveSignalResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[signalstore.RemoveSignalArgs, signalstore.RemoveSignalResult](
		"signalstore", signalstore.ActivityNameRemoveSignal, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, signalstore.RemoveSignalArgs{
		SignalName: signalName,
	}).Get(ctx)
}

// Connection-level activity helpers
func executeCreateWorkItem(ctx workflow.Context, conn *Connection, update *workItemUpdates) (*createWorkItemResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[createWorkItemArgs, createWorkItemResult](
		ModuleName, ActivityCreateWorkItem, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, createWorkItemArgs{
		connectionArgs: connectionArgs{Connection: conn},
		Update:         update,
	}).Get(ctx)
}

func executeGetCreateMeta(ctx workflow.Context, conn *Connection, projectID, issueTypeID string, startAt, pageSize int) (*getCreateMetaResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[getCreateMetaArgs, getCreateMetaResult](
		ModuleName, ActivityGetCreateMeta, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, getCreateMetaArgs{
		Connection:  conn,
		ProjectID:   projectID,
		IssueTypeID: issueTypeID,
		StartAt:     startAt,
		PageSize:    pageSize,
	}).Get(ctx)
}

func executeSearchWorkItems(ctx workflow.Context, conn *Connection, jql string) (*searchWorkItemsResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[searchWorkItemsArgs, searchWorkItemsResult](
		ModuleName, ActivitySearchMultiple, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, searchWorkItemsArgs{
		Connection: conn,
		JQL:        jql,
	}).Get(ctx)
}

// Helper activity functions
func executeHtmlToText(ctx workflow.Context, html string) (*htmlToTextResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[htmlToTextArgs, htmlToTextResult](
		ModuleName, ActivityHtmlToText, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, htmlToTextArgs{HTML: html}).Get(ctx)
}

func executeMediaID(ctx workflow.Context, conn *Connection, mediaURL string) (*mediaIDResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[mediaIDArgs, mediaIDResult](
		ModuleName, ActivityMediaID, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, mediaIDArgs{
		Connection: conn,
		MediaURL:   mediaURL,
	}).Get(ctx)
}

func executeFindUserByEmail(ctx workflow.Context, conn *Connection, email string) (*findUserByEmailResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[findUserByEmailArgs, findUserByEmailResult](
		ModuleName, ActivityUserFindByEmail, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, findUserByEmailArgs{
		Connection: conn,
		Email:      email,
	}).Get(ctx)
}

func executeWorkItemCaseJQLMatch(ctx workflow.Context, items []workItemCaseJQLMatchItem) (*workItemCaseJQLMatchResult, error) {
	fn := temporalutil.NewExecuteActivityFunc[workItemCaseJQLMatchArgs, workItemCaseJQLMatchResult](
		ModuleName, ActivityWorkItemCaseJQLMatch, nil, temporalutil.DefaultFastTimeout)
	return fn(ctx, workItemCaseJQLMatchArgs{
		Items: items,
	}).Get(ctx)
}

// Updated stamps default to wall-clock because the REST list/get endpoints
// don't surface real per-key timestamps; Cloud callers layer real ones via
// propertyTimestamps.
func fetchAllProperties(ctx context.Context, client *connectionImpl, issueKey string, keys []*models.PropertyScheme) (*workItemPropertiesResult, error) {
	now := models.DateTimeScheme(time.Now())
	result := &workItemPropertiesResult{}
	for _, k := range keys {
		prop, resp, err := client.IssuePropertyGet(ctx, issueKey, k.Key)
		if err != nil {
			return nil, atlassian.ErrorFromResponse(resp, err)
		}
		result.Properties = append(result.Properties, struct {
			models.EntityPropertyScheme
			Updated *models.DateTimeScheme `json:"updated"`
		}{
			EntityPropertyScheme: *prop,
			Updated:              &now,
		})
	}
	return result, nil
}

// Chunk size is set so that one issue.properties.updated(k) call per key
// stays under the expression engine's 10-expensive-op cap with a margin.
// A single unfiltered expression blew the budget on issues with ≥4
// properties, which is what the chunking solves.
func propertyTimestamps(ctx context.Context, client *connectionImpl, issueKey string, keys []*models.PropertyScheme) (map[string]*models.DateTimeScheme, error) {
	const chunkSize = 9
	stamps := make(map[string]*models.DateTimeScheme, len(keys))
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := make([]string, 0, end-start)
		for _, k := range keys[start:end] {
			chunk = append(chunk, k.Key)
		}
		var batch []struct {
			Key     string                 `json:"key"`
			Updated *models.DateTimeScheme `json:"updated"`
		}
		resp, err := atlassian.ExpressionEvaluate(ctx, client.Connector(),
			map[string]any{
				"issue":  map[string]any{"key": issueKey},
				"custom": map[string]any{"keys": map[string]any{"type": "json", "value": chunk}},
			},
			`keys.map(k => ({key: k, updated: issue.properties.updated(k)}))`,
			&batch)
		err = atlassian.ErrorFromResponse(resp, err)
		if err != nil {
			return nil, err
		}
		for _, kt := range batch {
			stamps[kt.Key] = kt.Updated
		}
	}
	return stamps, nil
}

// connection args and results are for activities that provide information that are not from a specific work item.
type (
	connectionArgs struct {
		Connection *Connection
	}

	createWorkItemArgs struct {
		connectionArgs
		Update *workItemUpdates
	}
	createWorkItemResult struct {
		WorkItem *WorkItem
	}

	getCreateMetaArgs struct {
		Connection  *Connection
		ProjectID   string
		IssueTypeID string
		StartAt     int
		PageSize    int
	}
	getCreateMetaResult struct {
		Total      int                                `json:"total,omitempty"`
		StartAt    int                                `json:"start_at,omitempty"`
		MaxResults int                                `json:"max_results,omitempty"`
		Fields     []*atlassian.WorkItemFieldMetadata `json:"fields,omitempty"`
	}

	getSpaceArgs struct {
		connectionArgs
		SpaceKeyOrID string
	}
	getSpaceResult struct {
		Space *models.ProjectScheme
	}

	getWorkItemArgs struct {
		connectionArgs
		KeyOrID string
	}

	searchWorkItemArgs struct {
		Connection *Connection
		JQL        string
	}
	searchWorkItemResult struct {
		WorkItem *WorkItem
	}

	searchWorkItemsArgs struct {
		Connection *Connection
		JQL        string
	}
	searchWorkItemsResult struct {
		WorkItems []*WorkItem
	}

	serverInfoArgs struct {
		Connection *Connection
		Info       *models.ServerInformationScheme
	}
	serverInfoResult struct {
		Info *models.ServerInformationScheme
	}
)

// work item args and result type are for activities that are focused on a particular work item.
type (
	workItemArgs struct {
		Connection *Connection
		WorkItem   *WorkItem
	}

	workItemAttachArgs struct {
		workItemArgs
		File *scriptrt.File
	}
	workItemAttachResult struct {
		ID       string
		Content  string
		MimeType string
	}

	workItemChangeLogArgs struct {
		workItemArgs
		StartAt  int
		PageSize int
	}
	workItemChangeLogResult struct {
		Page *atlassian.WorkItemChangelogPageScheme
	}

	workItemCommentAddArgs struct {
		Connection   *Connection
		IssueKeyOrID string
		// Comment is the request payload — *models.IssueCommentScheme or
		// *writeCommentSchemeWithClear depending on whether the caller asked
		// to clear visibility.
		Comment any
		Expand  []string
	}
	workItemCommentAddResult struct {
		Comment *atlassian.WorkItemCommentScheme
	}

	workItemCommentEditArgs struct {
		Connection   *Connection
		IssueKeyOrID string
		CommentID    string
		Comment      any
		Expand       []string
	}
	workItemCommentEditResult struct {
		Comment *atlassian.WorkItemCommentScheme
	}

	workItemCommentListArgs struct {
		Connection   *Connection
		IssueKeyOrID string
		CommentIDs   []string
		Expand       []string
		StartAt      int
	}
	workItemCommentListResult struct {
		Comments []*atlassian.WorkItemCommentScheme
		// NextStartAt = 0 signals done. Otherwise the caller should
		// re-invoke with this value as StartAt to fetch the next batch.
		NextStartAt int
	}

	workItemCommentPageArgs struct {
		workItemArgs
		StartAt  int
		PageSize int
	}
	workItemCommentPageResult struct {
		Page *atlassian.WorkItemCommentPageScheme
	}

	workItemEditArgs struct {
		workItemArgs
		Update *workItemUpdates
	}
	workItemEditResult struct {
		WorkItem     *WorkItem
		CommentCount *int
	}

	workItemGetArgs struct {
		workItemArgs
		Fields     []string
		Properties []string
	}
	workItemGetResult struct {
		FieldMap *atlassian.WorkItemScheme
		Bytes    bytes.Buffer
	}

	workItemPropertiesArgs struct {
		workItemArgs
		Since         time.Time
		Participation []string
	}
	workItemPropertiesResult struct {
		Properties []struct {
			models.EntityPropertyScheme
			Updated *models.DateTimeScheme `json:"updated"`
		}
	}

	workItemRemoteLinkGetArgs struct {
		workItemArgs
		RemoteLinkID string
	}
	workItemRemoteLinkGetResult struct {
		Link *models.RemoteLinkScheme
	}

	workItemRemoteLinkUpdateArgs struct {
		workItemArgs
		RemoteLink *models.RemoteLinkScheme
	}
	workItemRemoteLinkUpdateResult struct{}

	workItemSetPropertyArgs struct {
		workItemArgs
		Key   string
		Value any
	}
	workItemSetpropertyResult struct{}

	workItemTransitionArgs struct {
		workItemArgs
		Transition *models.IssueTransitionScheme
	}
	workItemTransitionResult struct{}

	workItemCaseJQLMatchArgs struct {
		Items []workItemCaseJQLMatchItem
	}
	workItemCaseJQLMatchItem struct {
		ConnectionName string
		WorkItemKey    string
		WorkItemID     string
		JQL            string
	}
	workItemCaseJQLMatchResult struct {
		MatchingIndices []int
		MatchValues     []string // value for each matching index (e.g. the JQL that matched), same order as MatchingIndices
		Errors          []string // conditions that could not be checked
	}
)

// these helper activities provide values that aren't directly from Jira.
type (
	htmlToTextArgs struct {
		HTML string
	}
	htmlToTextResult struct {
		Text string
	}

	mediaIDArgs struct {
		Connection *Connection
		MediaURL   string
	}
	mediaIDResult struct {
		ID string
	}
)

type (
	findUserByEmailArgs struct {
		Connection *Connection
		Email      string
	}
	findUserByEmailResult struct {
		AccountID   string
		Name        string
		DisplayName string
	}
)

// registerActivities registers all Jira activities with the worker
func registerActivities(w worker.Worker, clients *jiraClientProvider) {
	registerConnectionActivities(w, clients)
	registerWorkItemReadActivities(w, clients)
	registerWorkItemWriteActivities(w, clients)
	registerTransitionGraphActivity(w, clients)
	registerHelperActivities(w, clients)
	registerPollerActivities(w, clients)
}

// registerConnectionActivities registers connection-level activities
func registerConnectionActivities(w worker.Worker, clients *jiraClientProvider) {
	temporalutil.RegisterActivity(w, string(ModuleName), ActivityCreateWorkItem, func(ctx context.Context, args createWorkItemArgs) (*createWorkItemResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		wi, err := atlassian.ErrorFromResponseWithValue(client.IssueCreate(ctx, args.Update))
		if err != nil {
			return nil, err
		}
		if wi.Fields == nil {
			// issue create only returns ID, Key, and Self. We'll harvest from our inputs to fill in the rest.
			prj, _ := atlassian.CoerceViaJSONTo[*models.ProjectScheme](args.Update.Fields["project"])
			it, _ := atlassian.CoerceViaJSONTo[*models.IssueTypeScheme](args.Update.Fields["issuetype"])

			wi.Fields = &models.IssueFieldsScheme{
				Project:   prj,
				IssueType: it,
			}
		}
		return &createWorkItemResult{
			WorkItem: workItemFromIssueScheme(args.Connection, wi),
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivityUserFindByEmail, func(ctx context.Context, args findUserByEmailArgs) (*findUserByEmailResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		users, err := atlassian.ErrorFromResponseWithValue(client.UserSearch(ctx, args.Email))
		if err != nil {
			return nil, err
		}
		user, err := matchUserByEmail(users, args.Email)
		if err != nil {
			return nil, err
		}
		return &findUserByEmailResult{AccountID: user.AccountID, Name: user.Name, DisplayName: user.DisplayName}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivityGetCreateMeta, func(ctx context.Context, args getCreateMetaArgs) (*getCreateMetaResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		payload, err := atlassian.ErrorFromResponseWithValue(client.IssueMetadataFetchFieldMappings(ctx, args.ProjectID, args.IssueTypeID, args.StartAt, args.PageSize))
		if err != nil {
			return nil, err
		}

		// V3 uses "fields", V2 uses "values" for the same array.
		type rawPage struct {
			Total      int                                `json:"total,omitempty"`
			StartAt    int                                `json:"startAt,omitempty"`
			MaxResults int                                `json:"maxResults,omitempty"`
			Fields     []*atlassian.WorkItemFieldMetadata `json:"fields,omitempty"`
			Values     []*atlassian.WorkItemFieldMetadata `json:"values,omitempty"`
		}
		var raw rawPage
		if err := json.Unmarshal([]byte(payload.Raw), &raw); err != nil {
			return nil, fmt.Errorf("failed to deserialize field definitions: %w", err)
		}
		page := &getCreateMetaResult{
			Total:      raw.Total,
			StartAt:    raw.StartAt,
			MaxResults: raw.MaxResults,
			Fields:     append(raw.Fields, raw.Values...),
		}

		return page, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityGetSpace, func(ctx context.Context, args getSpaceArgs) (*getSpaceResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		space, err := atlassian.ErrorFromResponseWithValue(client.ProjectGet(ctx, args.SpaceKeyOrID, []string{"issueType"}))
		if err != nil {
			return nil, err
		}
		return &getSpaceResult{
			Space: space,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityGetWorkItem, func(ctx context.Context, args getWorkItemArgs) (*searchWorkItemResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		issue, resp, err := client.IssueGet(ctx, args.KeyOrID, []string{"project", "issuetype"})
		if errors.Is(err, models.ErrNotFound) {
			return nil, temporal.NewNonRetryableApplicationError("work item not found", "not found", models.ErrNotFound)
		}
		if err = atlassian.ErrorFromResponse(resp, err); err != nil {
			return nil, err
		}
		return &searchWorkItemResult{
			WorkItem: workItemFromIssueScheme(args.Connection, issue),
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivitySearch, func(ctx context.Context, args searchWorkItemArgs) (*searchWorkItemResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		results, err := atlassian.ErrorFromResponseWithValue(client.IssueSearchJQL(ctx, args.JQL, []string{"project", "issuetype"}, nil, 10, ""))
		if err != nil {
			return nil, err
		}
		if len(results.Issues) > 1 {
			return nil, fmt.Errorf("query resulted in more than one work item")
		}
		if len(results.Issues) == 0 {
			return nil, temporal.NewNonRetryableApplicationError("query returned no results", "not found", models.ErrNotFound)
		}
		wi := results.Issues[0]
		return &searchWorkItemResult{
			WorkItem: workItemFromIssueScheme(args.Connection, wi),
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivitySearchMultiple, func(ctx context.Context, args searchWorkItemsArgs) (*searchWorkItemsResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		results, err := atlassian.ErrorFromResponseWithValue(client.IssueSearchJQL(ctx, args.JQL, []string{"project", "issuetype"}, nil, 200, ""))
		if err != nil {
			return nil, err
		}
		workItems := make([]*WorkItem, len(results.Issues))
		for i, wi := range results.Issues {
			workItems[i] = workItemFromIssueScheme(args.Connection, wi)
		}
		return &searchWorkItemsResult{
			WorkItems: workItems,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityServerInfo, func(ctx context.Context, args serverInfoArgs) (*serverInfoResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		info, err := atlassian.ErrorFromResponseWithValue(client.ServerInfo(ctx))
		if err != nil {
			return nil, err
		}
		return &serverInfoResult{
			Info: info,
		}, nil
	}, temporalutil.DefaultFastTimeout)
}

// registerWorkItemReadActivities registers workitem read-only activities
func registerWorkItemReadActivities(w worker.Worker, clients *jiraClientProvider) {
	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemChangeLog, func(ctx context.Context, args workItemChangeLogArgs) (*workItemChangeLogResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		changelog, err := atlassian.ErrorFromResponseWithValue(atlassian.WorkItemChangeLogPage(ctx, client.Connector(), args.WorkItem.ID, args.StartAt, args.PageSize))
		if err != nil {
			return nil, err
		}
		return &workItemChangeLogResult{
			Page: changelog,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemCommentPage, func(ctx context.Context, args workItemCommentPageArgs) (*workItemCommentPageResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		commentsPage, err := atlassian.ErrorFromResponseWithValue(client.IssueCommentGets(ctx, args.WorkItem.ID, "+created", []string{"renderedBody", "properties"}, args.StartAt, args.PageSize))
		if err != nil {
			return nil, err
		}
		return &workItemCommentPageResult{
			Page: commentsPage,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	// One round trip per call. Pagination/chunking lives in
	// getCommentsByIDs on the workflow side, mirroring the
	// ActivityWorkItemCommentPage / getAllComments split.
	//
	// 1000 is Jira's documented per-call limit on /comment/list IDs and
	// a sane page size for v2's paginated /issue/{key}/comment fallback.
	const commentBulkPageSize = 1000
	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemCommentList, func(ctx context.Context, args workItemCommentListArgs) (*workItemCommentListResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		if client.IsV3() {
			// v3: send a chunk of up to 1000 IDs in one POST. NextStartAt
			// advances by chunk size until we've covered the full ID list.
			if args.StartAt >= len(args.CommentIDs) {
				return &workItemCommentListResult{}, nil
			}
			end := min(args.StartAt+commentBulkPageSize, len(args.CommentIDs))
			var comments []*atlassian.WorkItemCommentScheme
			comments, err = atlassian.ErrorFromResponseWithValue(client.IssueCommentList(ctx, args.CommentIDs[args.StartAt:end], args.Expand))
			if err != nil {
				return nil, err
			}
			next := 0
			if end < len(args.CommentIDs) {
				next = end
			}
			return &workItemCommentListResult{Comments: comments, NextStartAt: next}, nil
		}

		// v2: Server/DC has no /comment/list. Page through /issue/{key}/comment
		// and filter to the wanted IDs.
		if args.IssueKeyOrID == "" {
			return nil, fmt.Errorf("v2 comment bulk requires IssueKeyOrID")
		}
		var page *atlassian.WorkItemCommentPageScheme
		page, err = atlassian.ErrorFromResponseWithValue(client.IssueCommentGets(ctx, args.IssueKeyOrID, "", args.Expand, args.StartAt, commentBulkPageSize))
		if err != nil {
			return nil, err
		}
		want := make(map[string]struct{}, len(args.CommentIDs))
		for _, id := range args.CommentIDs {
			want[id] = struct{}{}
		}
		var matched []*atlassian.WorkItemCommentScheme
		for _, c := range page.Comments {
			if _, ok := want[c.ID]; ok {
				matched = append(matched, c)
			}
		}
		next := 0
		fetched := len(page.Comments)
		if fetched > 0 && args.StartAt+fetched < page.Total {
			next = args.StartAt + fetched
		}
		return &workItemCommentListResult{Comments: matched, NextStartAt: next}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemFieldMap, func(ctx context.Context, args workItemGetArgs) (*workItemGetResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		issue, resp, err := atlassian.GetWorkItem(ctx, client.Connector(), args.WorkItem.ID,
			&atlassian.GetWorkItemOptions{
				Fields:     args.Fields,
				Properties: args.Properties,
				Expand:     []string{"renderedFields", "names", "schema", "editmeta", "transitions"},
			})
		err = atlassian.ErrorFromResponse(resp, err)
		if err != nil {
			return nil, err
		}
		return &workItemGetResult{
			FieldMap: issue,
			Bytes:    resp.Bytes,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemProperties, func(ctx context.Context, args workItemPropertiesArgs) (*workItemPropertiesResult, error) {
		// Skip every HTTP round trip when the participation list cannot
		// admit any name. A list with only negations (including [] and
		// ["-*all"]) defaults to exclude under propertyMatches.
		hasInclusion := false
		for _, f := range args.Participation {
			if !strings.HasPrefix(f, "-") {
				hasInclusion = true
				break
			}
		}
		if !hasInclusion {
			return &workItemPropertiesResult{}, nil
		}
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}
		keys, resp, err := client.IssuePropertyGets(ctx, args.WorkItem.Key)
		if err != nil {
			return nil, atlassian.ErrorFromResponse(resp, err)
		}
		// Skip non-participating keys before any value or timestamp lookup
		// so the caller's filter saves the round trips it implies.
		participating := keys.Keys[:0]
		for _, k := range keys.Keys {
			if propertyMatches(k.Key, args.Participation) {
				participating = append(participating, k)
			}
		}
		result, err := fetchAllProperties(ctx, client, args.WorkItem.Key, participating)
		if err != nil {
			return nil, err
		}
		if !client.IsV3() {
			return result, nil
		}
		// Degrade silently when the expression call fails (license,
		// permissions, budget exceeded). Returning the unfiltered result
		// keeps the workflow progressing rather than crashing on tenant-specific
		// budget overruns.
		stamps, err := propertyTimestamps(ctx, client, args.WorkItem.Key, participating)
		if err != nil {
			return result, nil
		}
		filtered := &workItemPropertiesResult{}
		for _, p := range result.Properties {
			stamp, ok := stamps[p.Key]
			if !ok {
				continue
			}
			if !time.Time(*stamp).After(args.Since) {
				continue
			}
			p.Updated = stamp
			filtered.Properties = append(filtered.Properties, p)
		}
		return filtered, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemGetRemoteLink, func(ctx context.Context, args workItemRemoteLinkGetArgs) (*workItemRemoteLinkGetResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		remotelink, err := atlassian.ErrorFromResponseWithValue(client.IssueLinkRemoteGet(ctx, args.WorkItem.ID, args.RemoteLinkID))
		if err != nil {
			return nil, err
		}
		return &workItemRemoteLinkGetResult{
			Link: remotelink,
		}, nil
	}, temporalutil.DefaultFastTimeout)
}

// registerWorkItemWriteActivities registers workitem write/modify activities
func registerWorkItemWriteActivities(w worker.Worker, clients *jiraClientProvider) {
	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemAttach, func(ctx context.Context, args workItemAttachArgs) (*workItemAttachResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		f, err := args.File.Open(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to open file: %w", err)
		}
		defer f.Close()

		attachment, err := atlassian.ErrorFromResponseWithValue(client.IssueAttachmentAdd(ctx, args.WorkItem.ID, args.File.Name, f))
		if err != nil {
			return nil, err
		}

		return &workItemAttachResult{
			ID:       attachment[0].ID,
			Content:  attachment[0].Content,
			MimeType: attachment[0].MimeType,
		}, nil
	}, temporalutil.Timeout{
		StartToClose:    time.Hour,
		ScheduleToClose: 12 * time.Hour,
	})

	temporalutil.RegisterActivity(w, ModuleName, ActivityWorkItemUpdate, func(ctx context.Context, args workItemEditArgs) (*workItemEditResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		wi, resp, err2 := client.IssueUpdate(ctx, args.WorkItem.ID, args.Update)
		if respErr := atlassian.ErrorFromResponse(resp, err2); respErr != nil {
			return nil, respErr
		}
		var commentCount *int
		if wi.Fields != nil && wi.Fields.Comment != nil {
			count := len(wi.Fields.Comment.Comments)
			commentCount = &count
		}
		return &workItemEditResult{
			WorkItem:     workItemFromIssueScheme(args.Connection, wi),
			CommentCount: commentCount,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemCommentAdd, func(ctx context.Context, args workItemCommentAddArgs) (*workItemCommentAddResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}
		var comment *atlassian.WorkItemCommentScheme
		comment, err = atlassian.ErrorFromResponseWithValue(client.IssueCommentAdd(ctx, args.IssueKeyOrID, args.Comment, args.Expand))
		if err != nil {
			return nil, err
		}
		return &workItemCommentAddResult{Comment: comment}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemCommentEdit, func(ctx context.Context, args workItemCommentEditArgs) (*workItemCommentEditResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}
		var comment *atlassian.WorkItemCommentScheme
		comment, err = atlassian.ErrorFromResponseWithValue(client.IssueCommentEdit(ctx, args.IssueKeyOrID, args.CommentID, args.Comment, args.Expand))
		if err != nil {
			return nil, err
		}
		return &workItemCommentEditResult{Comment: comment}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemRemoteLinkUpdate, func(ctx context.Context, args workItemRemoteLinkUpdateArgs) (*workItemRemoteLinkUpdateResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		// remote links can have several actions, we'll encode them as follows:
		// added - the object field will be non-nil
		// updated by globalID - object non-nil, globablID non-empty (create & update with a global ID is the same API call)
		// updated by linkID - object non-nil, ID non-empty
		// removed by globalID - object is nil, globalID is set
		// removed by linkID - object is nil, ID is set
		if args.RemoteLink.Object == nil {
			// we're removing a link
			if args.RemoteLink.GlobalID != "" {
				// remove by global id
				if err := atlassian.ErrorFromResponse(client.IssueLinkRemoteDeleteByGlobalID(ctx, args.WorkItem.ID, args.RemoteLink.GlobalID)); err != nil {
					return nil, err
				}
				return &workItemRemoteLinkUpdateResult{}, nil
			}
			if args.RemoteLink.ID != 0 {
				// remove by id
				if err := atlassian.ErrorFromResponse(client.IssueLinkRemoteDeleteByID(ctx, args.WorkItem.ID, fmt.Sprint(args.RemoteLink.ID))); err != nil {
					return nil, err
				}
				return &workItemRemoteLinkUpdateResult{}, nil
			}
		}
		if args.RemoteLink.GlobalID == "" && args.RemoteLink.ID != 0 {
			// try to update an existing link with this id
			// if we fail, fallback to adding one by removing the id
			if err := atlassian.ErrorFromResponse(client.IssueLinkRemoteUpdate(ctx, args.WorkItem.ID, fmt.Sprint(args.RemoteLink.ID), args.RemoteLink)); err == nil {
				return &workItemRemoteLinkUpdateResult{}, nil
			}
		}
		// add the link (or update it if it has a global id)
		args.RemoteLink.ID = 0 // if this has a globalID then ignore the linkid
		if _, err := atlassian.ErrorFromResponseWithValue(client.IssueLinkRemoteCreate(ctx, args.WorkItem.ID, args.RemoteLink)); err != nil {
			return nil, err
		}
		return &workItemRemoteLinkUpdateResult{}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemSetProperty, func(ctx context.Context, args workItemSetPropertyArgs) (*workItemSetpropertyResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		if err := atlassian.ErrorFromResponse(client.IssuePropertySet(ctx, args.WorkItem.ID, args.Key, args.Value)); err != nil {
			return nil, err
		}
		return &workItemSetpropertyResult{}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, string(ModuleName), ActivityWorkItemTransition, func(ctx context.Context, args workItemTransitionArgs) (*workItemTransitionResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		// although the Move() call accepts fields & updates, like the Edit() call above,
		// you can only change fields on the transition screen, so its actually pretty
		// limited in what you can update - so we ignore that parameter.
		if err := atlassian.ErrorFromResponse(client.IssueMove(ctx, args.WorkItem.ID, args.Transition.ID, nil)); err != nil {
			return nil, err
		}
		return &workItemTransitionResult{}, nil
	}, temporalutil.DefaultFastTimeout)
}

// registerHelperActivities registers utility/helper activities
func registerHelperActivities(w worker.Worker, clients *jiraClientProvider) {
	temporalutil.RegisterActivity(w, string(ModuleName), ActivityHtmlToText, func(ctx context.Context, args htmlToTextArgs) (*htmlToTextResult, error) {
		// html2text makes extensive use of non-deterministic map reads.
		// to avoid nondeterminism errors, we call it in an activity.
		txt, err := html2text.FromString(args.HTML, html2text.Options{PrettyTables: true})
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError("could not create text from HTML", "", err)
		}
		return &htmlToTextResult{
			Text: txt,
		}, nil
	}, temporalutil.DefaultFastTimeout)

	temporalutil.RegisterActivity(w, ModuleName, ActivityMediaID, func(ctx context.Context, args mediaIDArgs) (*mediaIDResult, error) {
		client, err := clients.Client(ctx, args.Connection.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to create client: %w", err)
		}

		if !client.IsV3() {
			// v2 (Jira Server/DC) attachments are served directly and do not redirect
			// through Atlassian media services, so no media UUID exists.
			return nil, nil
		}

		noRedirectClient := new(http.Client)
		c := client.GetHTTPClient()
		if c == nil {
			return nil, nil
		}
		// shallow copy the http client
		*noRedirectClient = *c

		noRedirectClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			// force the client to not redirect
			return http.ErrUseLastResponse
		}

		req, err := client.NewRequest(ctx, http.MethodHead, args.MediaURL, "", nil)
		if err != nil {
			return nil, err
		}

		resp, err := noRedirectClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		location := resp.Header.Get("Location")
		// media ID is a UUID available in the URL of this form: https://api.media.atlassian.com/file/<media-id>/binary
		parts := strings.Split(location, "/file/")
		if len(parts) < 2 {
			return nil, fmt.Errorf("media services URL %q string does not contain '/file/'", location)
		}

		// The second part should contain the UUID followed by "/"
		remainingParts := parts[1]
		subParts := strings.Split(remainingParts, "/")
		mediaID := subParts[0]

		return &mediaIDResult{
			ID: mediaID,
		}, nil
	}, temporalutil.DefaultFastTimeout)
}

// registerPollerActivities registers poller-related activities
func registerPollerActivities(w worker.Worker, clients *jiraClientProvider) {
	temporalutil.RegisterActivity(w, ModuleName, ActivityWorkItemCaseJQLMatch, func(ctx context.Context, args workItemCaseJQLMatchArgs) (*workItemCaseJQLMatchResult, error) {
		matched, errs := matchWorkItemCaseJQLs(ctx, clients, args.Items)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		result := &workItemCaseJQLMatchResult{}
		temporary := false
		for idx, item := range args.Items {
			if err := errs[idx]; err != nil {
				temporary = temporary || isTemporaryJiraError(err)
				result.Errors = append(result.Errors, fmt.Sprintf("work item %s on connection %q, condition %q: %s",
					item.WorkItemKey, item.ConnectionName, item.JQL, shortErrorText(err)))
			} else if matched[idx] {
				result.MatchingIndices = append(result.MatchingIndices, idx)
				result.MatchValues = append(result.MatchValues, item.JQL)
			}
		}
		// The next poll can come after a short wait has timed out, so give Jira a
		// moment to recover first. A longer outage must not hold up the matches.
		if temporary && activity.GetInfo(ctx).Attempt < caseJQLMatchAttempts {
			return nil, errors.New(strings.Join(result.Errors, "; "))
		}
		return result, nil
	}, temporalutil.DefaultFastTimeout)
}

// caseJQLMatchAttempts is how often a batch is checked while Jira fails temporarily.
const caseJQLMatchAttempts = 3

// caseJQLSearchesPerConnection is how many conditions are checked at the same time, so one
// that Jira never answers does not hold up the others.
const caseJQLSearchesPerConnection = 5

// isTemporaryJiraError reports whether trying again could help. Jira's client errors
// are already marked non-retryable, and a provider's connections never change.
func isTemporaryJiraError(err error) bool {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.NonRetryable() {
		return false
	}
	return !errors.Is(err, errConnectionNotFound)
}

// shortErrorText keeps a proxy's HTML error page from pushing a batch over Temporal's
// payload limit, which would lose the matches too.
func shortErrorText(err error) string {
	const maxLen = 500
	text := err.Error()
	if len(text) <= maxLen {
		return text
	}
	return strings.ToValidUTF8(text[:maxLen], "") + "..."
}

// matchWorkItemCaseJQLs checks the connections side by side, and a few conditions at a time
// on each, so a slow one doesn't use up the time of the others.
func matchWorkItemCaseJQLs(ctx context.Context, clients *jiraClientProvider, items []workItemCaseJQLMatchItem) ([]bool, []error) {
	// Matches are lost if the attempt runs out of time, so stop early enough to return them.
	ctx, cancel := context.WithTimeout(ctx, temporalutil.DefaultFastTimeout.StartToClose*3/4)
	defer cancel()
	// Hundreds of workflows can wait at once, mostly for the same few conditions, so
	// the items that share a connection and a condition also share a search.
	byConnection := map[string]map[string][]int{}
	for idx, item := range items {
		if item.JQL == "" {
			continue
		}
		if byConnection[item.ConnectionName] == nil {
			byConnection[item.ConnectionName] = map[string][]int{}
		}
		byJQL := byConnection[item.ConnectionName]
		byJQL[item.JQL] = append(byJQL[item.JQL], idx)
	}
	matched := make([]bool, len(items))
	errs := make([]error, len(items))
	check := func(indices ...int) error {
		found, err := searchWorkItemCaseJQL(ctx, clients, items, indices)
		for _, idx := range indices {
			matched[idx], errs[idx] = found[items[idx].WorkItemID], err
		}
		return err
	}
	var wg sync.WaitGroup
	for _, byJQL := range byConnection {
		wg.Go(func() {
			var searches errgroup.Group
			searches.SetLimit(caseJQLSearchesPerConnection)
			// Keep checking after an error, so one bad condition does not hold up the other waiters.
			for _, indices := range byJQL {
				indices := indices
				searches.Go(func() error {
					if errors.Is(check(indices...), errSharedSearchRejected) {
						for _, idx := range indices {
							_ = check(idx)
						}
					}
					return nil
				})
			}
			_ = searches.Wait()
		})
	}
	wg.Wait()
	return matched, errs
}

// errSharedSearchRejected means Jira refused a search for several work items. A single one can
// be the cause, so they have to be checked one at a time.
var errSharedSearchRejected = errors.New("search for several work items rejected")

// searchWorkItemCaseJQL returns the IDs of the work items that match. The items at indices
// must have the same connection and condition.
func searchWorkItemCaseJQL(ctx context.Context, clients *jiraClientProvider, items []workItemCaseJQLMatchItem, indices []int) (map[string]bool, error) {
	client, err := clients.Client(ctx, items[indices[0]].ConnectionName)
	if err != nil {
		return nil, fmt.Errorf("failed to get client: %w", err)
	}

	// Build JQL query: "(key = ITEM-123) AND (user_jql)" or "(key in (ITEM-123, ITEM-456)) AND (user_jql)".
	// Script tests that fake Jira match the first form as text.
	keys := make([]string, len(indices))
	for i, idx := range indices {
		keys[i] = items[idx].WorkItemKey
	}
	keyJQL := "key = " + keys[0]
	if len(keys) > 1 {
		keyJQL = fmt.Sprintf("key in (%s)", strings.Join(keys, ", "))
	}
	fullJQL := fmt.Sprintf("(%s) AND (%s)", keyJQL, items[indices[0]].JQL)
	results, resp, err := client.IssueSearchJQL(ctx, fullJQL, []string{"id"}, nil, len(keys), "")
	if len(keys) > 1 && resp != nil && resp.StatusCode == http.StatusBadRequest {
		return nil, errSharedSearchRejected
	}
	if err = atlassian.ErrorFromResponse(resp, err); err != nil {
		return nil, fmt.Errorf("failed to search JQL: %w", err)
	}
	found := make(map[string]bool, len(results.Issues))
	for _, issue := range results.Issues {
		found[issue.ID] = true
	}
	return found, nil
}

// Package-level helper functions for paginated and composite activity execution

func getAllCreateMeta(ctx workflow.Context, conn *Connection, projectID, issueTypeID string) ([]*atlassian.WorkItemFieldMetadata, error) {
	startAt := 0
	var pages []*atlassian.WorkItemFieldMetadata
	for {
		result, err := executeGetCreateMeta(ctx, conn, projectID, issueTypeID, startAt, 100)
		if err != nil {
			return nil, err
		}
		if result == nil || result.Fields == nil {
			break
		}
		pages = append(pages, result.Fields...)

		startAt += len(result.Fields)
		if startAt >= result.Total {
			break
		}
	}
	return pages, nil
}

func getAllComments(ctx workflow.Context, wi *WorkItem) ([]*atlassian.WorkItemCommentScheme, error) {
	var comments []*atlassian.WorkItemCommentScheme
	startAt := 0
	maxResults := 100
	for {
		result, err := wi.executeWorkItemCommentPage(ctx, startAt, maxResults)
		if err != nil {
			return nil, err
		}
		if result == nil || result.Page == nil {
			break
		}
		comments = append(comments, result.Page.Comments...)
		startAt += len(result.Page.Comments)
		if startAt >= result.Page.Total {
			break
		}
	}
	return comments, nil
}

// getCommentsByIDs drives ActivityWorkItemCommentList to completion. The
// activity does one round trip; this wrapper loops on NextStartAt until
// the activity reports done. IDs are sorted up-front for cache-key
// stability across runs that produce the same set in different orders.
func getCommentsByIDs(ctx workflow.Context, wi *WorkItem, commentIDs, expand []string) ([]*atlassian.WorkItemCommentScheme, error) {
	if len(commentIDs) == 0 {
		return nil, nil
	}
	sorted := append([]string(nil), commentIDs...)
	slices.Sort(sorted)

	var all []*atlassian.WorkItemCommentScheme
	startAt := 0
	for {
		result, err := wi.executeWorkItemCommentList(ctx, sorted, expand, startAt)
		if err != nil {
			return nil, err
		}
		all = append(all, result.Comments...)
		if result.NextStartAt == 0 {
			break
		}
		startAt = result.NextStartAt
	}
	return all, nil
}

func getAllChangeLogs(ctx workflow.Context, wi *WorkItem) ([]*models.IssueChangelogHistoryScheme, error) {
	var changelogs []*models.IssueChangelogHistoryScheme
	startAt := 0
	pageSize := 100
	for {
		result, err := wi.executeWorkItemChangeLog(ctx, startAt, pageSize)
		if err != nil {
			return nil, err
		}
		if result == nil || result.Page == nil {
			break
		}
		changelogs = append(changelogs, result.Page.Values...)
		startAt += len(result.Page.Values)
		if startAt >= result.Page.Total {
			break
		}
	}
	return changelogs, nil
}

func updateWorkItem(ctx workflow.Context, wi *WorkItem, update *workItemUpdates) (*workItemEditResult, error) {
	switch {
	case update.IsEmpty():
		// do nothing. there's nothing to do.
	case wi.Key == "":
		// we're creating a new work item
		result, err := executeCreateWorkItem(ctx, &Connection{Name: wi.ConnectionName}, update)
		if err != nil {
			return nil, err
		}
		wi = result.WorkItem
	case update.IsSparse():
		// jira requires that fields or updates be set when using the issue update api,
		// so if we're not setting either of those, we need to use a different api.
		for _, property := range update.Properties {
			if _, err := wi.executeWorkItemSetProperty(ctx, property.Key, property.Value); err != nil {
				return nil, fmt.Errorf("failed to set property %q: %w", property.Key, err)
			}
		}
	default:
		result, err := wi.executeWorkItemEdit(ctx, update)
		if err != nil {
			return nil, fmt.Errorf("failed to edit work item: %w", err)
		}
		wi = result.WorkItem
	}

	if update.Transition != nil {
		// the issue edit api ignores transitions, so we have to handle that separately.
		if _, err := wi.executeWorkItemTransition(ctx, update.Transition); err != nil {
			return nil, err
		}
	}

	return &workItemEditResult{
		WorkItem: wi,
	}, nil
}

func workItemFromIssueScheme(conn *Connection, wi *models.IssueScheme) *WorkItem {
	workItem := &WorkItem{
		ConnectionName: conn.Name,
		Key:            wi.Key,
		ID:             wi.ID,
		Self:           wi.Self,
	}
	if wi.Fields != nil && wi.Fields.Project != nil {
		workItem.ProjectTypeKey = wi.Fields.Project.ProjectTypeKey
	}
	return workItem
}
