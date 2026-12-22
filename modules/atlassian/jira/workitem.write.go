// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"errors"
	"fmt"
	"slices"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

// Write applies revisions to the work item. Only the fields the revisions
// touch are fetched from Jira; WithFieldParticipation filters which revisions
// are applied and defaults to all of them.
func (wi *WorkItem) Write(ctx workflow.Context, revisions []*messaging.Revision, options ...ConfigOption) error {
	revisions = writableRevisions(ctx, revisions)
	cfg, err := newConfigFromWorkItem(ctx, wi, append(options, forWrite(revisions))...)
	if err != nil {
		return err
	}
	updatedWi, err := processRevisions(ctx, cfg, revisions)
	if err != nil {
		return err
	}
	*wi = *updatedWi
	return nil
}

// writableRevisions keeps label revisions out of recorded histories. Writes used to
// ignore them, so they neither fetched the current labels nor sent an edit.
func writableRevisions(ctx workflow.Context, revisions []*messaging.Revision) []*messaging.Revision {
	isLabels := func(rev *messaging.Revision) bool { return rev.Element() == messaging.ElementTags }
	if !slices.ContainsFunc(revisions, isLabels) ||
		workflow.GetVersion(ctx, "jira-write-labels", workflow.DefaultVersion, 1) == 1 {
		return revisions
	}
	return slices.DeleteFunc(slices.Clone(revisions), isLabels)
}

func createWorkItem(ctx workflow.Context, connectionName string, revisions []*messaging.Revision, options ...ConfigOption) (*WorkItem, error) {
	project, ok := FieldValue(revisions, "project", messaging.FormatText).(string)
	if !ok || project == "" {
		return nil, fmt.Errorf("a project must be specified")
	}
	issuetype, ok := FieldValue(revisions, "issuetype", messaging.FormatText).(string)
	if !ok || issuetype == "" {
		return nil, fmt.Errorf("an issue type must be specified")
	}
	revisions = writableRevisions(ctx, revisions)
	cfg, err := newConfigForCreate(ctx, connectionName, project, issuetype, options...)
	if err != nil {
		return nil, err
	}
	wi, err := processRevisions(ctx, cfg, revisions)
	if err != nil {
		return nil, err
	}
	return wi, nil
}

// shouldSkipCommentRevision reports whether a comment revision must be
// dropped on write. The decision uses revision metadata only, never the
// body, so callers can override visibility between read and write by
// editing headers without having the body re-parsed against them.
//
// Two independent claims can narrow a comment:
//   - JSDPublic axis: an explicit jsd_public=false header is a JSM
//     internal note. Writing it elsewhere would leak the note to a
//     destination that won't internally-scope it.
//   - Visibility axis: a jira.comment_visibility header restricts the
//     comment to a role/group. The role must be on publicRoles for the
//     write to land. Mirrors the read-side filter so the same allow-list
//     gates both directions of a sync.
//
// privateComments=true bypasses both axes.
func shouldSkipCommentRevision(rev *messaging.Revision, privateComments bool, publicRoles []string) bool {
	if privateComments {
		return false
	}
	var jsdPublic bool
	if ok := rev.Header(MetadataKeyJSDPublic, &jsdPublic); ok && !jsdPublic {
		return true
	}
	var visibility *CommentVisibility
	if ok := rev.Header(MetadataKeyCommentVisibility, &visibility); ok && visibility != nil {
		for _, role := range publicRoles {
			if visibility.Value == role {
				return false
			}
		}
		return true
	}
	return false
}

func processRevisions(ctx workflow.Context, cfg *config, revisions []*messaging.Revision) (*WorkItem, error) {
	update := new(workItemUpdates)

	var reverrs []error
	// go through all of the revisions and convert them to field updates
	for _, rev := range revisions {
		switch rev.Element() {
		case messaging.ElementMetadata:
			if k, ok := rev.Key(); ok && cfg.PropertyShouldApply(k) {
				if v, ok := rev.Content(messaging.FormatJSON); ok {
					update.Properties = append(update.Properties, &models.EntityPropertyScheme{
						Key:   k,
						Value: v,
					})
				}
			}
		default:
			meta := cfg.FieldMetadata(fieldIDForRevision(rev))
			if meta == nil {
				workflow.GetLogger(ctx).Debug("no edit metadata available for field", "rev", rev)
				continue
			}
			if cfg.FieldShouldApply(meta.Key) {
				if meta.Key == "comment" {
					if shouldSkipCommentRevision(rev, cfg.PrivateComments, cfg.PublicRoles) {
						continue
					}
					// if we're writing comments, get the existing comments, in case we
					// are editing or removing them. Edits and removals identify their
					// target by item hint, so a plain add needs no existing comments.
					var itemHint string
					targetsExisting := rev.Header(MetadataKeyItemHint, &itemHint) && itemHint != ""
					if _, ok := cfg.FieldValues["comment"]; !ok && (!cfg.narrowFetch || targetsExisting) {
						// if key isn't set, then we're creating a new ticket, so nothign to get.
						if cfg.WorkItem.Key != "" {
							comments, err := getAllComments(ctx, cfg.WorkItem)
							if err != nil {
								return nil, err
							}
							if cfg.narrowFetch {
								// AddRevision reads the current value as a comment page, the
								// same shape the issue fetch returns.
								cfg.FieldValues["comment"] = &atlassian.WorkItemCommentPageScheme{Comments: comments}
							} else {
								// Recorded histories stored the bare slice, which AddRevision
								// can't search by item hint, so their edits were added as new
								// comments. Keep that for replay.
								cfg.FieldValues["comment"] = comments
							}
						}
					}
				}
				if err := update.AddRevision(meta, true, cfg.FieldValue(meta.Key), rev); err != nil {
					reverrs = append(reverrs, err)
					if cfg.FailFast {
						return nil, err
					}
				}
			}
		}
	}

	if len(reverrs) > 0 {
		return nil, errors.Join(reverrs...)
	}

	// We want the update to appear as atomic as possible, however, we're
	// limited by a few things:
	// 1. only one comment can be added/edited at a time
	// 2. attachments in comments are non-obvious and tricky (see below)
	// 3. Remote links must be updated specially, since they are not fields

	// Consequently, we'll do updates in this order:
	// 1. update fields, including any transitions
	// 2. add any attachments
	// 3. update each comment, being mindful of comment attachments
	// 4. update each remote link

	// Attachments in comments are stored in a "media" Atlassian Document
	// Format block. This block has an ID for the attachment, but that ID
	// is not the Jira attachment ID, it is instead a media services ID.
	// Media services is an opaque service that actually stores the content
	// of the attachment, but has no public API.
	// We can obtain the media services ID by doing a HEAD request on the
	// attachment content URL and inspecting the redirect location. Obviously
	// this is undocumented and fragile but does allow for comments to be moved
	// from one workitem to another.
	// Once we have the media services ID, we can use that to map back to the
	// attachment ID so we can update the media block.

	// first, collect the comments, and remove them from the update
	var comments []map[string]any
	if update.Operations != nil {
		comments = update.Operations["comment"]
		delete(update.Operations, "comment")
	}

	// apply the update. This will update any non-comment fields
	// if we're creating a ticket, it'll create a new work item
	// and return it.
	if update.IsEmpty() && cfg.WorkItem.Key == "" {
		return nil, fmt.Errorf("no actionable fields found in revisions; ticket would not be created")
	}
	if !update.IsEmpty() {
		result, err := updateWorkItem(ctx, cfg.WorkItem, update)
		if err != nil {
			return nil, err
		}
		*cfg.WorkItem = *result.WorkItem
	}

	// During collection, we marked any comments with attachments with a
	// metadata property that mapped the media ID to the attachment.
	// We'll add attachments for each revision for an attachment,
	// but also for any media ID mapped attachment as well - these represent
	// attachments that were part of the comment, but not part of the messaging
	// spec (possibly because they're part of ticket syncing and the attachment was
	// added before the sync start time).
	// We can then go determine the media IDs for all of the added attachments
	// and rewrite the comment.

	allAttachments := make(map[string]*scriptrt.File)
	for _, f := range wfutil.Iterate(update.AttachmentMediaIDs) {
		// Unresolved media ids are carried as nil (see the read side's
		// media ID -> attachment lookup), meaning we have no attachment to
		// re-upload for them; skip rather than dereference.
		if f != nil && f.FileSourceInternalID != "" {
			allAttachments[f.FileSourceInternalID] = f
		}
	}
	for _, f := range update.Attachments {
		if f.FileSourceInternalID != "" {
			allAttachments[f.FileSourceInternalID] = f
		}
	}

	type mediaIDMapping struct{ Content, MediaID, MimeType string }
	attachmentMediaIDs := make(map[string]*mediaIDMapping)

	for _, a := range wfutil.Iterate(allAttachments) {
		attach, err := cfg.WorkItem.executeWorkItemAttach(ctx, a)
		if err != nil {
			return nil, err
		}
		// record any new attachments
		attachmentMediaIDs[a.FileSourceInternalID] = &mediaIDMapping{
			Content:  attach.Content,
			MimeType: attach.MimeType,
		}
	}

	// add/edit go through the dedicated /issue/{key}/comment endpoints on
	// new workflows so Properties survive (Cloud's update.comment.add bundle
	// drops them silently). Workflows started before this version replay
	// through the legacy bundle path so their event histories stay
	// deterministic. remove always uses the bundle path until we add a
	// dedicated delete activity.
	useCommentEndpoints := workflow.GetVersion(ctx, "jira-comment-dedicated-endpoints", workflow.DefaultVersion, 1) != workflow.DefaultVersion
	for _, ops := range comments {
		for op, c := range wfutil.Iterate(ops) {
			comment, hasScheme := commentSchemeFromOp(c)
			if op != "remove" && hasScheme {
				visitCommentMediaNodes(comment.Body, func(n *models.CommentNodeScheme) {
					if id, ok := n.Attrs["id"].(string); ok {
						if originFile, ok := update.AttachmentMediaIDs[id]; ok && originFile != nil {
							if mapping, ok := attachmentMediaIDs[originFile.FileSourceInternalID]; ok {
								if mapping.MediaID == "" {
									result, err := executeMediaID(ctx, &Connection{Name: cfg.WorkItem.ConnectionName}, mapping.Content)
									if err != nil {
										return
									}
									if result != nil {
										// v3: store the media UUID for later use
										attachmentMediaIDs[originFile.FileSourceInternalID].MediaID = result.ID
										// MIME types are only needed by the v2 wiki renderer; Cloud rejects them in ADF.
										mapping.MimeType = ""
									} else {
										// v2: no media UUID exists; use the content URL so the
										// ADF → Wiki Markup conversion renders a proper attachment link
										attachmentMediaIDs[originFile.FileSourceInternalID].MediaID = mapping.Content
									}
								}
								// rewrite the media id to the newly attached file
								m := attachmentMediaIDs[originFile.FileSourceInternalID]
								n.Attrs["id"] = m.MediaID
								if m.MimeType != "" {
									n.Attrs["mimeType"] = m.MimeType
								}
							}
						}
					}
				})
			}
			if useCommentEndpoints && op == "add" {
				if _, err := cfg.WorkItem.executeWorkItemCommentAdd(ctx, c, nil); err != nil {
					return nil, err
				}
				continue
			}
			if useCommentEndpoints && op == "edit" {
				if !hasScheme || comment.ID == "" {
					return nil, fmt.Errorf("comment edit requires an existing comment ID")
				}
				if _, err := cfg.WorkItem.executeWorkItemCommentEdit(ctx, comment.ID, c, nil); err != nil {
					return nil, err
				}
				continue
			}
			commentUpdate := &workItemUpdates{
				Operations: map[string][]map[string]any{
					"comment": {{op: c}},
				},
			}
			if _, err := cfg.WorkItem.executeWorkItemEdit(ctx, commentUpdate); err != nil {
				return nil, err
			}
		}
	}

	for _, rl := range update.RemoteLinks {
		if _, err := cfg.WorkItem.executeWorkItemRemoteLinkUpdate(ctx, rl); err != nil {
			return nil, err
		}
	}

	return cfg.WorkItem, nil
}
