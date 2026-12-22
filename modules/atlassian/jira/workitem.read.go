// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"iter"
	"maps"
	"net/mail"
	"slices"
	"strconv"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

// Read gets the set of revisions that have been applied to a Jira work item. We can specify a time interval and only include changes that
// happen within it.
// There are several classes of changes that may have occurred, and we may use the work item's change log to determine if and when a change occurred.

// Fields:
// 	Field changes are listed in the changelog. In general, we use the changelog 'created' field to determine if the change happened within the
// 	time interval for which we want to produce the mutation. If a field has been updated, then we will provide the complete field value, even if some
// 	changes to the field has happened outside the observation interval (as in a field that holds multiple values).
// 	Some fields are handled specially.
// 	Summary (message):
// 	    The summary field is written as a message mutation.
// 	Labels (tags):
// 	    The label field is written as a tag mutation.
// 	Status:
// 	    The status field is written as a transition mutation.

// Attachments:
//     attachment changes don't show up in the changelog, but attachments can only be added and have a 'created' field
//     indicating when they were attached which we can compare to the observation interval. Only those within the window are returned.

// Comments:
//     comments sometimes show up in changelog, so we can't rely on it. Each comment has a 'created' and and 'updated' field
//     indicating when the comment was first written or modified. Only those commments created or modified within the window are returned.
//     Note: It is possible to delete a comment, and that will show up in the changelog, but there is not sufficient information to
//     identify the comment that was deleted, so deletions will not appear in the mutation.

// RemoteLinks (link):
//     Remote links do not contain a 'created' field, but they do appear in the changelog as fieldId = [RemoteRemoteIssueLink | RemoteWorkItemLink].
//     The ID of the link is in the changelog's 'from' and/or 'to' fields. These may be used to identify append, update or remove operations.

// IssueLinks:
//     Issue links show up in the changelog but do not have enough information to identify the link that is added and the issue link itself does not
//     have a timestamp. Because they cannot be reliably checked against the observation window, they are excluded.

// Properties (metadata):
//
//	Issue properties have 'created' fields that let us identify properties created in the time interval. Although properties can be deleted,
//	there isn't an available record of the removal, so they won't appear in the mutation. Generally we don't want to transfer properties
//	from one system to another, since they tend to be app specific, so we store properties as metadata.
//
// Field selection:
//
//	WithFieldParticipation chooses the fields to read, and only those are fetched from Jira. With no field list, only
//	status and summary are read. Pass ["*all"] to read every field. Comments are read only when "comment" is named,
//	and ["-*all"] reads no fields, for callers that only need properties. Exclusions on their own apply to the default,
//	so ["-summary"] reads status only; ["*all", "-comment"] reads everything but comments.
func (wi *WorkItem) Read(ctx workflow.Context, options ...ConfigOption) ([]*messaging.Revision, error) {
	workflow.GetLogger(ctx).Debug("workitem.read", "workitem", wi)
	cfg, err := newConfigFromWorkItem(ctx, wi, options...)
	if err != nil {
		return nil, err
	}
	var revisions []*messaging.Revision

	for _, seq := range []iter.Seq2[*messaging.Revision, error]{
		collectAssignmentRevisions(ctx, cfg),
		collectAttachmentRevisions(ctx, cfg),
		collectCommentRevisions(ctx, cfg),
		collectFieldRevisions(ctx, cfg),
		collectLinkRevisions(ctx, cfg),
		collectMessageRevisions(ctx, cfg),
		collectPropertyRevisions(ctx, cfg),
		collectTagRevisions(ctx, cfg),
		collectTransitionRevisions(ctx, cfg),
	} {
		for m, err := range seq {
			if err != nil {
				return nil, err
			}
			revisions = append(revisions, m)
		}
	}

	return revisions, nil
}

func collectAssignmentRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		fieldID := "assignee"
		if !cfg.FieldShouldApply(fieldID) {
			return
		}
		if assignee, err := atlassian.CoerceViaJSONTo[*models.UserDetailScheme](cfg.FieldValue(fieldID)); err == nil {
			if assignee == nil {
				yield(
					messaging.Assignment(
						append(standardMessagingOptions(ctx, cfg, fieldID, assignee),
							messaging.SetContent(fieldSchemaFormat(cfg.FieldSchema(fieldID)), map[string]any{
								"name":      nil,
								"accountId": nil,
							}),
							messaging.SetContent(messaging.FormatText, ""),
						)...), nil)
			} else {
				yield(
					messaging.Assignment(
						append(standardMessagingOptions(ctx, cfg, fieldID, assignee),
							messaging.SetContent(messaging.FormatEmail, (&mail.Address{
								Address: assignee.EmailAddress,
								Name:    assignee.DisplayName,
							}).String()),
							messaging.SetContent(fieldSchemaFormat(cfg.FieldSchema(fieldID)), cfg.FieldValue(fieldID)),
							messaging.SetHeader(MetadataKeyItemHint, assignee.AccountID),
						)...), nil)
			}
		}
	}
}

func collectAttachmentRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		fieldID := "attachment"
		if !cfg.FieldShouldApply(fieldID) {
			return
		}
		if attachments, err := atlassian.CoerceViaJSONTo[[]*models.IssueAttachmentScheme](cfg.FieldValue(fieldID)); err == nil {
			for _, attachment := range attachments {
				created, err := time.Parse(models.TimeFormat, attachment.Created)
				if err != nil {
					continue
				}
				if cfg.Since == nil || created.After(*cfg.Since) {
					if !yield(
						messaging.Attachment(
							append(standardMessagingOptions(ctx, cfg, "attachment", attachment),
								messaging.SetContent(messaging.FormatFile, attachmentToFile(cfg.WorkItem.ConnectionName, attachment)),
								messaging.Timestamp(created),
								messaging.SetHeader(MetadataKeyItemHint, attachment.ID),
							)...), nil) {
						return
					}
				}
			}
		}
	}
}

// appendJSDPublicHeader adds the jira.jsd_public header only when the source
// comment carried an explicit jsdPublic claim. Non-JSM responses omit the
// field, so a nil jsdPublic must not surface as a synthetic false on the
// revision: the write side reads this header to decide whether to skip a
// comment, and a stray false would silently drop on-prem comments during
// sync.
func appendJSDPublicHeader(opts []messaging.Option, jsdPublic *bool) []messaging.Option {
	if jsdPublic == nil {
		return opts
	}
	return append(opts, messaging.SetHeader(MetadataKeyJSDPublic, *jsdPublic))
}

func collectCommentRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		if !cfg.FieldShouldApply("comment") {
			return
		}
		type commentHistory struct {
			Value     atlassian.WorkItemCommentScheme
			HTML      string
			Text      string
			created   time.Time
			updated   time.Time
			jsdPublic *bool
		}

		conn := &Connection{Name: cfg.WorkItem.ConnectionName}

		// Use comments from the issue GET response when available (up to 5000 most
		// recent, returned by Jira in ascending creation order). Fall back to the
		// paginated comment API only if the field value is missing or unparseable.
		var raw []*atlassian.WorkItemCommentScheme
		if commentPage, err := atlassian.CoerceViaJSONTo[*atlassian.WorkItemCommentPageScheme](cfg.FieldValue("comment")); err == nil && commentPage != nil {
			raw = commentPage.Comments
		} else {
			fetched, err := getAllComments(ctx, cfg.WorkItem)
			if err != nil {
				yield(nil, err)
				return
			}
			raw = fetched
		}

		// When comments come from the issue GET, RenderedBody is empty on each
		// comment. The rendered HTML lives in renderedFields.comment instead,
		// where each comment's "body" is an HTML string (not ADF). We deserialize
		// as a raw map since the typed IssueCommentPageScheme expects ADF for body.
		renderedBodies := map[string]string{}
		if rendered, ok := cfg.RenderedFieldValues["comment"]; ok && rendered != nil {
			if page, err := atlassian.CoerceViaJSONTo[map[string]any](rendered); err == nil {
				if commentsList, ok := page["comments"].([]any); ok {
					for _, c := range commentsList {
						if cm, ok := c.(map[string]any); ok {
							id, _ := cm["id"].(string)
							body, _ := cm["body"].(string)
							if id != "" && body != "" {
								renderedBodies[id] = body
							}
						}
					}
				}
			}
		}

		var comments []*commentHistory
		for _, comment := range raw {
			// Claims-based visibility: a comment is public unless a claim
			// narrows it. Visibility != nil restricts to a role/group; on
			// JSM, JSDPublic == &false is an internal note. Both axes are
			// independent. Either can make the comment non-public.
			public := comment.Visibility == nil
			if comment.JSDPublic != nil && !*comment.JSDPublic {
				public = false
			}
			isAllowed := public
			if !isAllowed && comment.Visibility != nil {
				for _, role := range cfg.PublicRoles {
					if comment.Visibility.Value == role {
						isAllowed = true
						break
					}
				}
			}
			if !cfg.PrivateComments && !isAllowed {
				continue
			}
			created, err := time.Parse(models.TimeFormat, comment.Created)
			if err != nil {
				continue
			}
			updated, err := time.Parse(models.TimeFormat, comment.Updated)
			if err != nil {
				continue
			}
			if updated.After(*cfg.Since) {
				html := comment.RenderedBody
				if html == "" {
					html = renderedBodies[comment.ID]
				}
				text := html
				if html != "" {
					if txtres, err := executeHtmlToText(ctx, html); err == nil {
						text = txtres.Text
					}
				}

				comments = append(comments, &commentHistory{
					Value:     *comment,
					HTML:      html,
					Text:      text,
					created:   created,
					updated:   updated,
					jsdPublic: comment.JSDPublic,
				})
			}
		}

		// sort them in ascending order.
		slices.SortStableFunc(comments, func(a, b *commentHistory) int {
			return a.updated.Compare(b.updated)
		})

		allMediaAttachments := make(map[string]string)

		for _, comment := range comments {
			stripped := &models.IssueCommentScheme{
				Body:       comment.Value.Body,
				Properties: comment.Value.Properties,
			}
			adf, err := atlassian.CoerceViaJSONTo[any](stripped)
			if err != nil {
				continue
			}

			// collect any media ids in the comment. These represent embedded
			// attachments (like images)
			mediaIDToAttachment := maps.Collect(func(yield func(string, *scriptrt.File) bool) {
				for _, k := range commentNodeMediaIDs(comment.Value.Body) {
					if !yield(k, nil) {
						return
					}
				}
			})

			opts := standardMessagingOptions(ctx, cfg, "comment", comment.Value)
			if len(mediaIDToAttachment) > 0 {
				if attachments, err := atlassian.CoerceViaJSONTo[[]*models.IssueAttachmentScheme](cfg.FieldValue("attachment")); err == nil {
					matched := 0
					for _, attachment := range attachments {
						if mediaID, ok := allMediaAttachments[attachment.Content]; ok {
							if _, ok := mediaIDToAttachment[mediaID]; ok {
								mediaIDToAttachment[mediaID] = attachmentToFile(cfg.WorkItem.ConnectionName, attachment)
							}
							continue
						}
						result, err := executeMediaID(ctx, conn, attachment.Content)
						if err == nil && result != nil {
							allMediaAttachments[attachment.Content] = result.ID
							if _, ok := mediaIDToAttachment[result.ID]; ok {
								mediaIDToAttachment[result.ID] = attachmentToFile(cfg.WorkItem.ConnectionName, attachment)
								matched++
								if matched >= len(attachments) {
									// if we've found all the attachments in this comment, stop
									break
								}
							}
						}
					}
				}
				opts = append(opts, messaging.SetHeader(MetadataKeyMediaIDMapping, mediaIDToAttachment))
			}

			if comment.Value.Visibility != nil {
				opts = append(opts, messaging.SetHeader(MetadataKeyCommentVisibility, (*CommentVisibility)(comment.Value.Visibility)))
			}
			opts = appendJSDPublicHeader(opts, comment.jsdPublic)

			// A comment created exactly at the read's start time was returned by
			// an earlier read, so only its edit is new. Report the edit time so
			// the caller's cursor moves past it.
			if !comment.created.After(*cfg.Since) {
				if !yield(
					messaging.Comment(
						append(opts,
							messaging.Description(fmt.Sprintf("%s updated a comment on %s", comment.Value.UpdateAuthor.DisplayName, comment.updated)),
							messaging.SetContent(messaging.FormatText, comment.Text),
							messaging.SetContent(messaging.FormatHTML, comment.HTML),
							messaging.SetContent(FormatComment, adf),
							messaging.Timestamp(comment.updated),
							messaging.SetHeader("author", &messaging.Author{
								Name:    comment.Value.UpdateAuthor.DisplayName,
								Address: comment.Value.UpdateAuthor.EmailAddress,
							}),
							messaging.SetHeader(MetadataKeyAuthorAccountID, comment.Value.UpdateAuthor.AccountID),
							messaging.SetHeader(MetadataKeyItemHint, comment.Value.Self),
						)...), nil) {
					return
				}
			} else {
				if !yield(
					messaging.Comment(
						append(opts,
							messaging.Description(fmt.Sprintf("%s created a comment on %s", comment.Value.UpdateAuthor.DisplayName, comment.created)),
							messaging.SetContent(messaging.FormatText, comment.Text),
							messaging.SetContent(messaging.FormatHTML, comment.HTML),
							messaging.SetContent(FormatComment, adf),
							messaging.Timestamp(comment.created),
							messaging.SetHeader("author", &messaging.Author{
								Name:    comment.Value.Author.DisplayName,
								Address: comment.Value.Author.EmailAddress,
							}),
							messaging.SetHeader(MetadataKeyAuthorAccountID, comment.Value.Author.AccountID),
							messaging.SetHeader(MetadataKeyItemHint, comment.Value.Self),
						)...), nil) {
					return
				}
			}
		}
	}
}

func collectFieldRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		for fieldID, fieldValue := range wfutil.Iterate(cfg.FieldValues) {
			switch fieldID {
			case "assignee", "attachment", "comment", "issuelinks", "labels", "status", "summary":
				// ignore
			default:
				if cfg.FieldShouldApply(fieldID) {
					if !yield(
						messaging.Field(cfg.FieldName(fieldID),
							append(standardMessagingOptions(ctx, cfg, fieldID, fieldValue),
								messaging.SetContent(messaging.FormatText, cfg.FieldText(ctx, fieldID)),
								messaging.SetContent(fieldSchemaFormat(cfg.FieldSchema(fieldID)), fieldValue),
								messaging.Timestamp(cfg.FieldUpdatedAt(fieldID)),
								messaging.SetHeader(MetadataKeyFieldID, fieldID),
							)...,
						), nil) {
						return
					}
				}
			}
		}
	}
}

func collectLinkRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		if !cfg.FieldShouldApply("RemoteWorkItemLink") {
			return
		}
		for _, h := range append(cfg.FieldChanges("*RemoteIssueLink"), cfg.FieldChanges("*RemoteWorkItemLink")...) {
			switch {
			case h.From != nil && h.To == nil:
				if !yield(
					messaging.Link(
						append(standardMessagingOptions(ctx, cfg, "", nil),
							messaging.Description(fmt.Sprintf("%s removed link %s", h.changedBy.EmailAddress, *h.FromString)),
							messaging.SetHeader(MetadataKeyItemHint, *h.From),
							messaging.Timestamp(h.changedAt),
						)...), nil) {
					return
				}
			case h.To == nil:
				continue
			case h.From == nil:
				result, err := cfg.WorkItem.executeWorkItemRemoteLinkGet(ctx, *h.To)
				if err != nil || result == nil || result.Link == nil {
					continue
				}
				linkJson, err := atlassian.CoerceToMap(result.Link)
				if err != nil {
					continue
				}
				opts := standardMessagingOptions(ctx, cfg, "", result.Link)
				if result.Link.GlobalID != "" {
					opts = append(opts, messaging.SetHeader(MetadataKeyRemoteLinkGlobalID, result.Link.GlobalID))
				}
				if !yield(
					messaging.Link(
						append(opts,
							messaging.Description(fmt.Sprintf("%s added link %s", h.changedBy.EmailAddress, *h.ToString)),
							messaging.SetHeader(MetadataKeyItemHint, *h.To),
							messaging.Timestamp(h.changedAt),
							messaging.SetContent(messaging.FormatURL, result.Link.Object.URL),
							messaging.SetContent(FormatJiraRemoteLink, linkJson),
						)...), nil) {
					return
				}
			case h.From == h.To:
				result, err := cfg.WorkItem.executeWorkItemRemoteLinkGet(ctx, *h.To)
				if err != nil {
					continue
				}
				linkJson, err := atlassian.CoerceToMap(result.Link)
				if err != nil {
					continue
				}
				opts := standardMessagingOptions(ctx, cfg, "", result.Link)
				if result.Link.GlobalID != "" {
					opts = append(opts, messaging.SetHeader(MetadataKeyRemoteLinkGlobalID, result.Link.GlobalID))
				}
				if !yield(
					messaging.Link(
						append(opts,
							messaging.Description(fmt.Sprintf("%s updated link %s", h.changedBy.EmailAddress, *h.ToString)),
							messaging.SetHeader(MetadataKeyItemHint, *h.To),
							messaging.Timestamp(h.changedAt),
							messaging.SetContent(messaging.FormatURL, result.Link.Object.URL),
							messaging.SetContent(FormatJiraRemoteLink, linkJson),
						)...), nil) {
					return
				}
			}
		}
	}
}

func collectMessageRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		fieldID := "summary"
		if !cfg.FieldShouldApply(fieldID) {
			return
		}
		if v := cfg.FieldValue(fieldID); v != nil {
			yield(
				messaging.Message(
					append(standardMessagingOptions(ctx, cfg, fieldID, ""),
						messaging.SetContent(messaging.FormatText, cfg.FieldText(ctx, fieldID)),
						messaging.Timestamp(cfg.FieldUpdatedAt(fieldID)),
					)...), nil)
		}
	}
}

func collectPropertyRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		since := time.Time{}
		if cfg.Since != nil {
			since = *cfg.Since
		}
		result, err := cfg.WorkItem.executeWorkItemProperties(ctx, since, cfg.PropertyParticipation)
		if err != nil {
			yield(nil, err)
			return
		}

		for _, p := range result.Properties {
			if cfg.PropertyShouldApply(p.Key) {
				if !yield(
					Property(p.Key, p.Value,
						messaging.Timestamp(*(*time.Time)(p.Updated)),
					), nil) {
					return
				}
			}
		}
	}
}

func collectTagRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		fieldID := "labels"
		if !cfg.FieldShouldApply(fieldID) {
			return
		}
		// Fetched values are decoded from JSON, so a list of labels arrives as []any.
		labels, err := atlassian.CoerceViaJSONTo[[]string](cfg.FieldValue(fieldID))
		// Reads used to drop labels. Recorded histories keep that, because a script
		// that sees them could take a different path on replay.
		if err == nil && len(labels) > 0 &&
			workflow.GetVersion(ctx, "jira-read-labels", workflow.DefaultVersion, 1) == 1 {
			yield(
				messaging.Tags(
					append(standardMessagingOptions(ctx, cfg, fieldID, labels),
						messaging.SetContent(messaging.FormatTokenList, labels),
						messaging.Timestamp(cfg.FieldUpdatedAt(fieldID)),
					)...), nil)
		}
	}
}

func collectTransitionRevisions(ctx workflow.Context, cfg *config) iter.Seq2[*messaging.Revision, error] {
	return func(yield func(*messaging.Revision, error) bool) {
		fieldID := "status"
		if !cfg.FieldShouldApply(fieldID) {
			return
		}
		if status := cfg.FieldValue(fieldID); status != nil {
			yield(
				Transition(cfg.FieldText(ctx, fieldID),
					append(standardMessagingOptions(ctx, cfg, fieldID, status),
						messaging.SetContent(FormatJiraStatus, status),
						messaging.Timestamp(cfg.FieldUpdatedAt(fieldID)),
					)...), nil)
		}
	}
}

func standardMessagingOptions(ctx workflow.Context, cfg *config, fieldID string, fieldValue any) []messaging.Option {
	internalID := ""
	var internalIDs []string
	name := ""
	var names []string
	coalesce := func(strs ...string) string {
		for _, s := range strs {
			if s != "" {
				return s
			}
		}
		return ""
	}
	opts := []messaging.Option{
		messaging.SetHeader("jira.workitem.key", cfg.WorkItem.Key),
		messaging.SetHeader("jira.workitem.id", cfg.WorkItem.Key),
	}

	switch fv := fieldValue.(type) {
	case map[string]any:
		if i, err := getStandardIDs(fv); err == nil {
			internalID = coalesce(i.AccountID, i.ID)
			name = coalesce(i.DisplayName, i.Name, i.Value)
		}
	case []map[string]any:
		for _, v := range fv {
			if i, err := getStandardIDs(v); err == nil {
				id := coalesce(i.AccountID, i.ID)
				n := coalesce(i.DisplayName, i.Name, i.Value)
				if id != "" {
					internalIDs = append(internalIDs, id)
				}
				if n != "" {
					names = append(names, n)
				}
			}
		}
	case []any:
		for _, v := range fv {
			if i, err := getStandardIDs(v); err == nil {
				id := coalesce(i.AccountID, i.ID)
				n := coalesce(i.DisplayName, i.Name, i.Value)
				if id != "" {
					internalIDs = append(internalIDs, id)
				}
				if n != "" {
					names = append(names, n)
				}
			}
		}
	case *models.UserDetailScheme:
		if fv != nil {
			// fv could be nil (meaning unassigned)
			internalID = fv.AccountID
			name = fv.DisplayName
		}
	case []*models.UserDetailScheme:
		for _, v := range fv {
			internalIDs = append(internalIDs, v.AccountID)
			names = append(names, v.DisplayName)
		}
	case *models.IssueCommentScheme:
		internalID = fv.ID
	case *models.RemoteLinkScheme:
		if fv != nil {
			internalID = strconv.Itoa(fv.ID)
			opts = append(opts, messaging.SetHeader("jira.global_id", fv.GlobalID))
		}
	}
	if fieldID != "" {
		opts = append(opts, messaging.SetHeader(MetadataKeyFieldID, fieldID))
	}
	if cfg.serverBaseURL == "" {
		conn := &Connection{Name: cfg.WorkItem.ConnectionName}
		if info, err := conn.ServerInfo(ctx); err == nil {
			cfg.serverBaseURL = info.BaseURL
		}
	}
	if cfg.serverBaseURL != "" {
		opts = append(opts, messaging.SetHeader("jira.server.base_url", cfg.serverBaseURL))
	}

	if internalID != "" {
		opts = append(opts, messaging.SetHeader("jira.internal_id", internalID))
	}
	if len(internalIDs) > 0 {
		opts = append(opts, messaging.SetHeader("jira.internal_ids", internalIDs))
	}
	if name != "" {
		opts = append(opts, messaging.SetContent(messaging.FormatToken, name))
	}
	if len(names) > 0 {
		opts = append(opts, messaging.SetContent(messaging.FormatTokenList, names))
	}
	return opts
}
