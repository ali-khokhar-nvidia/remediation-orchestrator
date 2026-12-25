// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// buildQueryJQL prepends default_query_fields as JQL clauses before the user query.
// Each key=value pair is formatted as `key = "value"` and joined into a parenthesised
// AND group, mirroring how jirasm prepends project/issuetype to all queries.
// If defaultQueryFields is empty the user query is returned unmodified.
func buildQueryJQL(defaultQueryFields map[string]any, userQuery string) string {
	if len(defaultQueryFields) == 0 {
		return userQuery
	}

	clauses := make([]string, 0, len(defaultQueryFields))
	for _, k := range workflow.DeterministicKeys(defaultQueryFields) {
		v := defaultQueryFields[k]
		var formatted string
		if s, ok := v.(string); ok {
			formatted = `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
		} else {
			formatted = fmt.Sprint(v)
		}
		clauses = append(clauses, fmt.Sprintf("%s = %s", k, formatted))
	}

	prefix := "(" + strings.Join(clauses, " AND ") + ")"
	if userQuery == "" {
		return prefix
	}
	return prefix + " AND " + userQuery
}

// fieldsToRevisionsWithDefaults converts jirasm-style field dict to revisions,
// applying connection defaults first; explicit fields override them.
func fieldsToRevisionsWithDefaults(summary string, defaults map[string]any, fields map[string]any) []*messaging.Revision {
	var revisions []*messaging.Revision

	for _, k := range workflow.DeterministicKeys(defaults) {
		if fields[k] == nil {
			revisions = append(revisions, createFieldRevision(k, defaults[k]))
		}
	}

	if summary != "" {
		revisions = append(revisions, messaging.Field("summary",
			messaging.SetContent(messaging.FormatText, summary),
			messaging.SetHeader(MetadataKeyFieldID, "summary")))
	}

	for _, k := range workflow.DeterministicKeys(fields) {
		revisions = append(revisions, createFieldRevision(k, fields[k]))
	}

	return revisions
}

// fieldsToRevisions converts jirasm-style field dict to revisions (without defaults)
func fieldsToRevisions(summary string, fields map[string]any) []*messaging.Revision {
	var revisions []*messaging.Revision

	// Add summary as a field revision if provided
	if summary != "" {
		revisions = append(revisions, messaging.Field("summary",
			messaging.SetContent(messaging.FormatText, summary),
			messaging.SetHeader(MetadataKeyFieldID, "summary")))
	}

	// Convert each field to a revision
	for _, k := range workflow.DeterministicKeys(fields) {
		v := fields[k]
		revisions = append(revisions, createFieldRevision(k, v))
	}

	return revisions
}

// createFieldRevision creates a field revision from name and value
func createFieldRevision(fieldNameOrID string, value any) *messaging.Revision {
	return messaging.Field(fieldNameOrID,
		messaging.SetContent(messaging.FormatText, value),
		messaging.SetHeader(MetadataKeyFieldID, fieldNameOrID))
}

// attachWithComment attaches a file and optionally adds a comment
func attachWithComment(ctx workflow.Context, wi *WorkItem, file *scriptrt.File, comment string) error {
	_, err := wi.executeWorkItemAttach(ctx, file)
	if err != nil {
		return fmt.Errorf("failed to attach file: %w", err)
	}

	if comment != "" {
		rev := messaging.Comment(
			messaging.SetContent(messaging.FormatText, comment))
		if err := wi.Write(ctx, []*messaging.Revision{rev}); err != nil {
			return fmt.Errorf("failed to add comment: %w", err)
		}
	}

	return nil
}

// getAttachments retrieves all attachments from a work item
func getAttachments(ctx workflow.Context, wi *WorkItem) ([]*scriptrt.File, error) {
	revisions, err := wi.Read(ctx, WithFieldParticipation([]string{"attachment"}))
	if err != nil {
		return nil, fmt.Errorf("failed to read attachments: %w", err)
	}

	return extractAttachments(revisions), nil
}

// extractAttachments extracts attachment files from revisions
func extractAttachments(revisions []*messaging.Revision) []*scriptrt.File {
	var files []*scriptrt.File

	for _, rev := range revisions {
		if key, ok := rev.Key(); ok && strings.EqualFold(key, "attachment") {
			// Extract file from revision content
			if val, ok := rev.Content(messaging.FormatJSON); ok {
				if attachmentData, ok := val.(map[string]any); ok {
					file := fileFromAttachmentData(attachmentData)
					if file != nil {
						files = append(files, file)
					}
				}
			}
		}
	}

	return files
}

// fileFromAttachmentData creates a scriptrt.File from attachment metadata
func fileFromAttachmentData(data map[string]any) *scriptrt.File {
	if data == nil {
		return nil
	}

	file := &scriptrt.File{}

	if filename, ok := data["filename"].(string); ok {
		file.Name = filename
	}
	if content, ok := data["content"].(string); ok {
		file.FileSourceInternalID = content
	}
	if size, ok := data["size"].(float64); ok {
		file.Size = int64(size)
	} else if size, ok := data["size"].(int64); ok {
		file.Size = size
	}

	// Set file source to jira module with connection name
	if file.FileSourceInternalID != "" {
		file.FileSource = ModuleName + ":attachment"
	}

	return file
}

// addComment adds a comment to a work item
func addComment(ctx workflow.Context, wi *WorkItem, comment string) error {
	rev := messaging.Comment(
		messaging.SetContent(messaging.FormatText, comment))
	if err := wi.Write(ctx, []*messaging.Revision{rev}); err != nil {
		return fmt.Errorf("failed to add comment: %w", err)
	}
	return nil
}

// getComments is gated by version because wi.Read schedules a different
// activity stream than the legacy executeWorkItemCommentPage loop, which
// would non-determinism-panic any in-flight workflow recorded against the
// old shape. New executions take the wi.Read path so legacy callers stop
// seeing the raw HTML RenderedBody leak through.
func getComments(ctx workflow.Context, wi *WorkItem) ([]*Comment, error) {
	v := workflow.GetVersion(ctx, "legacy-getcomments-via-wi-read", workflow.DefaultVersion, 1)
	if v == workflow.DefaultVersion {
		return getCommentsLegacy(ctx, wi)
	}
	return getCommentsViaRead(ctx, wi)
}

func getCommentsLegacy(ctx workflow.Context, wi *WorkItem) ([]*Comment, error) {
	var allCommentSchemes []*atlassian.WorkItemCommentScheme
	startAt := 0
	pageSize := 100

	for {
		result, err := wi.executeWorkItemCommentPage(ctx, startAt, pageSize)
		if err != nil {
			return nil, fmt.Errorf("failed to get comments: %w", err)
		}

		if result == nil || result.Page == nil || len(result.Page.Comments) == 0 {
			break
		}

		allCommentSchemes = append(allCommentSchemes, result.Page.Comments...)

		if len(result.Page.Comments) < pageSize {
			break
		}
		startAt += pageSize
	}

	comments := make([]*Comment, 0, len(allCommentSchemes))
	for _, c := range allCommentSchemes {
		comment := &Comment{ID: c.ID}
		if c.Author != nil {
			comment.Author = c.Author.DisplayName
		}
		if c.Body != nil {
			if c.RenderedBody != "" {
				comment.Body = c.RenderedBody
			} else {
				comment.Body = fmt.Sprint(c.Body)
			}
		}
		if c.Created != "" {
			if created, err := time.Parse(models.TimeFormat, c.Created); err == nil {
				comment.Created = created
			}
		}
		comment.Public = c.JSDPublic != nil && *c.JSDPublic
		comments = append(comments, comment)
	}
	return comments, nil
}

func getCommentsViaRead(ctx workflow.Context, wi *WorkItem) ([]*Comment, error) {
	revisions, err := wi.Read(ctx,
		WithFieldParticipation([]string{"comment"}),
		SetPrivateComments(true),
		SetSince(time.Time{}),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to read comments: %w", err)
	}
	comments := make([]*Comment, 0, len(revisions))
	for _, rev := range revisions {
		if rev.Element() != messaging.ElementComment {
			continue
		}
		comments = append(comments, commentRevisionToLegacy(rev))
	}
	return comments, nil
}

// commentRevisionToLegacy emits Body as wiki markup so legacy callers can
// round-trip it back into Jira; raw HTML or ADF JSON would corrupt the
// destination.
func commentRevisionToLegacy(rev *messaging.Revision) *Comment {
	c := &Comment{Body: legacyCommentBody(rev)}

	var itemHint string
	if rev.Header(MetadataKeyItemHint, &itemHint) {
		if _, _, commentID, ok := parseCommentSelfURL(itemHint); ok {
			c.ID = commentID
		}
	}

	var author string
	if rev.Header("author", &author) {
		c.Author = author
	}

	var ts time.Time
	if rev.Header(messaging.HeaderTimestamp, &ts) {
		c.Created = ts
	}

	public := true
	var jsdPublic bool
	if ok := rev.Header(MetadataKeyJSDPublic, &jsdPublic); ok && !jsdPublic {
		public = false
	}
	var vis *CommentVisibility
	if ok := rev.Header(MetadataKeyCommentVisibility, &vis); ok && vis != nil {
		public = false
	}
	c.Public = public

	return c
}

// legacyCommentBody mirrors the format priority used by the write side
// (workitem_updates.go) so a body read here can round-trip back through
// wi.Write without losing structure.
func legacyCommentBody(rev *messaging.Revision) string {
	if v, ok := rev.Content(FormatComment); ok && v != nil {
		if commentScheme, err := atlassian.CoerceViaJSONTo[map[string]any](v); err == nil {
			if body, ok := commentScheme["body"].(map[string]any); ok {
				if wiki, err := atlassian.ADFToWikiMarkup(body); err == nil {
					return wiki
				}
			}
		}
	}
	if v, ok := rev.Content(FormatADF); ok && v != nil {
		if body, err := atlassian.CoerceViaJSONTo[map[string]any](v); err == nil && body != nil {
			if wiki, err := atlassian.ADFToWikiMarkup(body); err == nil {
				return wiki
			}
		}
	}
	if v, ok := rev.Content(FormatJiraWiki); ok {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	if v, ok := rev.Content(messaging.FormatText); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// updateField updates a single field on a work item
func updateField(ctx workflow.Context, wi *WorkItem, fieldNameOrID string, value any) error {
	rev := createFieldRevision(fieldNameOrID, value)
	if err := wi.Write(ctx, []*messaging.Revision{rev}); err != nil {
		return fmt.Errorf("failed to update field %q: %w", fieldNameOrID, err)
	}
	return nil
}

const smStatusHistoryVersion = "jira-sm-legacy-status-history"

func getStatus(ctx workflow.Context, request *LegacyRequest, filters []string) (string, error) {
	if request.isServiceManagement && workflow.GetVersion(ctx, smStatusHistoryVersion, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		const pageSize = 50
		executeStatusPage := temporalutil.NewExecuteActivityFunc[smGetCustomerRequestStatusArgs, smGetCustomerRequestStatusResult](
			ModuleName, ActivitySMGetCustomerRequestStatus, nil, temporalutil.DefaultFastTimeout)
		var statuses []smStatusHistoryEntry
		for startAt := 0; ; {
			result, err := executeStatusPage(ctx, smGetCustomerRequestStatusArgs{
				ConnectionName: request.wi.ConnectionName,
				IssueKeyOrID:   request.wi.Key,
				StartAt:        startAt,
				PageSize:       pageSize,
			}).Get(ctx)
			if err != nil {
				return "", err
			}
			statuses = append(statuses, result.Statuses...)
			if result.IsLastPage || len(result.Statuses) == 0 {
				break
			}
			startAt += len(result.Statuses)
		}
		if len(statuses) == 0 {
			return "", errors.New("invalid status history returned")
		}
		slices.SortStableFunc(statuses, func(a, b smStatusHistoryEntry) int {
			return -a.StatusDate.Compare(b.StatusDate)
		})
		for _, status := range statuses {
			if status.Status == "" {
				continue
			}
			if len(filters) == 0 {
				return status.Status, nil
			}
			for _, filter := range filters {
				if strings.EqualFold(status.Status, filter) {
					return status.Status, nil
				}
			}
		}
		return "", nil
	}

	revisions, err := request.wi.Read(ctx, WithFieldParticipation([]string{"status"}))
	if err != nil {
		return "", fmt.Errorf("failed to read status: %w", err)
	}

	return extractStatus(revisions, filters), nil
}

// extractStatus extracts current or historical status from revisions
func extractStatus(revisions []*messaging.Revision, filters []string) string {
	// Convert filters to uppercase for case-insensitive comparison
	var upperFilters []string
	for _, f := range filters {
		upperFilters = append(upperFilters, strings.ToUpper(f))
	}

	// Search revisions in reverse (newest first) for status
	for i := len(revisions) - 1; i >= 0; i-- {
		rev := revisions[i]

		// Check if this is a status field (Transition revisions use element "status")
		if rev.Element() == messaging.ElementStatus {
			// FormatToken holds the name extracted from the status map by standardMessagingOptions
			// and is always the clean status name (e.g. "To Do"). FormatText holds cfg.FieldText
			// which falls back to fmt.Sprint(fieldValue) for tickets without changelog entries,
			// producing a raw map string. Prefer FormatToken.
			status := ""
			if val, ok := rev.Content(messaging.FormatToken); ok {
				status = fmt.Sprint(val)
			}
			if status == "" {
				if val, ok := rev.Content(messaging.FormatText); ok {
					status = fmt.Sprint(val)
				}
			}
			if status == "" {
				continue
			}

			// No filters? Return current status
			if len(filters) == 0 {
				return status
			}

			// Check if status matches any filter
			for _, filter := range upperFilters {
				if strings.EqualFold(status, filter) {
					return status
				}
			}
		}
	}

	return ""
}

// transitionState transitions a work item to a new state
func transitionState(ctx workflow.Context, wi *WorkItem, state string, comment string, fields map[string]any) error {
	revisions := []*messaging.Revision{Transition(state)}

	if comment != "" {
		revisions = append(revisions, messaging.Comment(
			messaging.SetContent(messaging.FormatText, comment)))
	}

	for _, k := range workflow.DeterministicKeys(fields) {
		v := fields[k]
		revisions = append(revisions, createFieldRevision(k, v))
	}

	if err := wi.Write(ctx, revisions); err != nil {
		return fmt.Errorf("failed to transition to %q: %w", state, err)
	}

	return nil
}

// transformWorkItem applies a template to a work item
func transformWorkItem(ctx workflow.Context, wi *WorkItem, template string) (string, error) {
	// Version gate: recorded histories fetched the work item before failing.
	if workflow.GetVersion(ctx, "jira-transform-skip-fetch", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		if _, err := wi.executeWorkItemGet(ctx, []string{"*all"}, []string{}); err != nil {
			return "", fmt.Errorf("failed to get work item data: %w", err)
		}
	}

	// Use the existing template mechanism
	// Note: This would need a new activity to be registered
	// For now, return a placeholder error
	return "", fmt.Errorf("transform not yet implemented in compat layer")
}

// waitForChange waits for a work item to match a JQL condition
func waitForChange(ctx workflow.Context, request *LegacyRequest, jql string, timeout string, retryFn scriptrt.Function) error {
	duration := 7 * 24 * time.Hour // default 1 week
	if timeout != "" {
		d, err := time.ParseDuration(timeout)
		if err != nil {
			return fmt.Errorf("invalid timeout duration %q: %w", timeout, err)
		}
		duration = d
	}

	singleRegistration := workflow.GetVersion(ctx, "jira-wait-for-change-single-registration", workflow.DefaultVersion, 1) != workflow.DefaultVersion
	var signalName string
	for {
		// Old histories created a new signal on each timeout and removed them in
		// reverse order on exit. New waits keep one signal across timeout callbacks.
		if !singleRegistration || signalName == "" {
			result, err := executeCreateWorkItemCaseJQLSignal(ctx, map[string]any{
				"connection_name": request.wi.ConnectionName,
				"work_item_key":   request.wi.Key,
				"work_item_id":    request.wi.ID,
				"jql":             jql,
			})
			if err != nil {
				return fmt.Errorf("failed to create signal: %w", err)
			}
			signalName = result.SignalName
			cleanupSignalName := signalName
			defer func() {
				cleanupCtx := ctx
				if singleRegistration {
					cleanupCtx, _ = workflow.NewDisconnectedContext(ctx)
				}
				_, _ = executeRemoveWorkItemCaseJQLSignal(cleanupCtx, cleanupSignalName)
			}()
		}

		// Wait for signal with timeout
		received, _ := workflow.GetSignalChannel(ctx, signalName).ReceiveWithTimeout(ctx, duration, nil)

		if received {
			return nil // JQL matched!
		}
		if singleRegistration && ctx.Err() != nil {
			return ctx.Err()
		}

		// Timeout occurred
		if retryFn == nil {
			return fmt.Errorf("timeout waiting for JQL: %s", jql)
		}

		result, err := retryFn(ctx, request)
		if err != nil {
			return fmt.Errorf("retry function failed: %w", err)
		}
		retry, ok := result.(starlark.Bool)
		if !ok {
			return fmt.Errorf("retry function must return bool, got %T", result)
		}
		if !retry {
			return fmt.Errorf("retry function returned false, stopping wait")
		}

		// Continue loop to retry
	}
}

// getFields retrieves specific field values as a dict
func getFields(ctx workflow.Context, wi *WorkItem, fields []string) (map[string]any, error) {
	revisions, err := wi.Read(ctx, WithFieldParticipation(fields))
	if err != nil {
		return nil, fmt.Errorf("failed to read fields: %w", err)
	}

	result := make(map[string]any)
	for _, fieldName := range fields {
		result[fieldName] = FieldValue(revisions, fieldName, messaging.FormatText)
	}

	return result, nil
}
