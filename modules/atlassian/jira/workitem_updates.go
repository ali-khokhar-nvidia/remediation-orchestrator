// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"errors"
	"fmt"
	"iter"
	"maps"
	"net/mail"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

var ErrTransitionNotFound = errors.New("TRANSITION_NOT_FOUND")

// commentVisibilityFromRevision returns a tristate for the visibility intent
// on a comment write:
//
//   - set=false             → header absent. Leave the comment's existing
//     visibility untouched on edit; no restriction on add.
//   - set=true, vis=nil     → caller asked to clear visibility (e.g. via
//     jira.comment_visibility(None)). Outbound JSON must include
//     "visibility": null so Jira removes the existing restriction.
//   - set=true, vis=non-nil → set or replace the visibility.
func commentVisibilityFromRevision(rev *messaging.Revision) (*models.CommentVisibilityScheme, bool, error) {
	var visibility *CommentVisibility
	if !rev.Header(MetadataKeyCommentVisibility, &visibility) {
		return nil, false, nil
	}
	if visibility == nil {
		return nil, true, nil
	}
	return (*models.CommentVisibilityScheme)(visibility), true, nil
}

// writeCommentSchemeWithClear is the outbound shape used when a write must
// emit "visibility": null (clear the existing restriction on a comment
// edit). Field-name shadowing in encoding/json puts the outer Visibility at
// depth 0, ahead of the upstream IssueCommentScheme.Visibility field which
// has a json:",omitempty" tag that would otherwise drop the nil value.
type writeCommentSchemeWithClear struct {
	*models.IssueCommentScheme
	Visibility *models.CommentVisibilityScheme `json:"visibility"`
}

// commentSchemeFromOp unwraps the underlying IssueCommentScheme from a
// comment add/edit/remove operation value. Callers downstream of
// AddRevision treat the operation generically and rely on this when they
// need access to the body or ID.
func commentSchemeFromOp(v any) (*models.IssueCommentScheme, bool) {
	switch c := v.(type) {
	case *models.IssueCommentScheme:
		return c, c != nil
	case *writeCommentSchemeWithClear:
		if c == nil {
			return nil, false
		}
		return c.IssueCommentScheme, c.IssueCommentScheme != nil
	}
	return nil, false
}

// applyCommentExtensions attaches Remediation Orchestrator write-side extensions (visibility
// tristate, properties) to the outbound comment. Properties land directly
// on the embedded IssueCommentScheme (which carries them via the Remediation Orchestrator
// patch). The visibility tristate may need a wrapper when the caller asked
// to clear visibility.
func applyCommentExtensions(comment *models.IssueCommentScheme, vis *models.CommentVisibilityScheme, visSet bool, properties []*models.EntityPropertyScheme) any {
	if len(properties) > 0 {
		comment.Properties = properties
	}
	if !visSet {
		return comment
	}
	if vis == nil {
		return &writeCommentSchemeWithClear{IssueCommentScheme: comment}
	}
	comment.Visibility = vis
	return comment
}

// commentPropertiesFromRevision extracts the properties intent from a
// comment revision's headers. Properties travel as a single dict keyed by
// MetadataKeyCommentProperties; this normalizes the dict into the
// EntityPropertyScheme array Jira expects on the wire. Iteration is in
// deterministic key order so workflow replay sees the same payload twice.
func commentPropertiesFromRevision(rev *messaging.Revision) []*models.EntityPropertyScheme {
	var raw map[string]any
	if !rev.Header(MetadataKeyCommentProperties, &raw) {
		return nil
	}
	if len(raw) == 0 {
		return nil
	}
	props := make([]*models.EntityPropertyScheme, 0, len(raw))
	for k, v := range wfutil.Iterate(raw) {
		props = append(props, &models.EntityPropertyScheme{Key: k, Value: v})
	}
	return props
}

// workItemUpdates represents the set of changes that are to be applied to a work item. It includes field changes, comments, attachments and remote links.
type workItemUpdates struct {
	Fields             map[string]any                 `json:"fields,omitempty"`
	HistoryMetadata    any                            `json:"historyMetadata,omitempty"`
	Properties         []*models.EntityPropertyScheme `json:"properties,omitempty"`
	Transition         *models.IssueTransitionScheme  `json:"transition,omitempty"`
	Operations         map[string][]map[string]any    `json:"update,omitempty"`
	Attachments        []*scriptrt.File               `json:"-"`
	AttachmentMediaIDs map[string]*scriptrt.File      `json:"-"`
	RemoteLinks        []*models.RemoteLinkScheme     `json:"-"`

	// matchEmptyIDs treats two missing identifiers as equal when matching a value to
	// a field's options, which picks the first option. It also lets a list that matches
	// no option clear the field. Only for recorded histories.
	matchEmptyIDs bool
}

func (u *workItemUpdates) IsEmpty() bool {
	return u.Fields == nil &&
		len(u.Operations) == 0 &&
		u.HistoryMetadata == nil &&
		len(u.Properties) == 0 &&
		u.Transition == nil
}

func (u *workItemUpdates) IsSparse() bool {
	return u.Fields == nil &&
		len(u.Operations) == 0
}

func (u *workItemUpdates) Add(fieldID string, value any) {
	if value == nil {
		return
	}
	if u.Operations == nil {
		u.Operations = make(map[string][]map[string]any)
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		for i := 0; i < rv.Len(); i++ {
			u.Operations[fieldID] = append(u.Operations[fieldID], map[string]any{"add": rv.Index(i).Interface()})
		}
		return
	}
	u.Operations[fieldID] = append(u.Operations[fieldID], map[string]any{"add": value})
}

func (u *workItemUpdates) Edit(fieldID string, value any) {
	if value == nil {
		return
	}
	if u.Operations == nil {
		u.Operations = make(map[string][]map[string]any)
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		for i := 0; i < rv.Len(); i++ {
			u.Operations[fieldID] = append(u.Operations[fieldID], map[string]any{"edit": rv.Index(i).Interface()})
		}
		return
	}
	u.Operations[fieldID] = append(u.Operations[fieldID], map[string]any{"edit": value})
}

func (u *workItemUpdates) Remove(fieldID string, value any) {
	if value == nil {
		return
	}
	if u.Operations == nil {
		u.Operations = make(map[string][]map[string]any)
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		for i := 0; i < rv.Len(); i++ {
			u.Operations[fieldID] = append(u.Operations[fieldID], map[string]any{"remove": rv.Index(i).Interface()})
		}
		return
	}
	u.Operations[fieldID] = append(u.Operations[fieldID], map[string]any{"remove": value})
}

func (u *workItemUpdates) Set(fieldID string, value any) {
	if value == nil {
		return
	}
	if u.Fields == nil {
		u.Fields = make(map[string]any)
	}
	// create requires the use of fields for "set" operations.
	u.Fields[fieldID] = value
}

func (u *workItemUpdates) AddRevision(meta *atlassian.WorkItemFieldMetadata, canMerge bool, currentValue any, rev *messaging.Revision) error {
	if meta.Schema.System == "attachment" {
		if v, ok := rev.Content(messaging.FormatFile); ok {
			if file, ok := v.(*scriptrt.File); ok {
				u.Attachments = append(u.Attachments, file)
			}
		}
		return nil
	}

	var mediaIDMappings map[string]*scriptrt.File
	if rev.Header(MetadataKeyMediaIDMapping, &mediaIDMappings) {
		if u.AttachmentMediaIDs == nil {
			u.AttachmentMediaIDs = make(map[string]*scriptrt.File)
		}
		maps.Copy(u.AttachmentMediaIDs, mediaIDMappings)
	}

	nativeFormat := fieldSchemaFormat(meta.Schema)

	class := meta.Schema.Custom
	if class == "" {
		class = meta.Schema.System
	}

	content := func(formats ...string) iter.Seq2[string, any] {
		return func(yield func(string, any) bool) {
			for _, format := range formats {
				v, ok := rev.Content(format)
				if ok {
					if !yield(format, v) {
						return
					}
				}
			}
		}
	}

	canAdd := slices.Contains(meta.Operations, "add")
	canEdit := slices.Contains(meta.Operations, "edit")
	canSet := slices.Contains(meta.Operations, "set")
	canRemove := slices.Contains(meta.Operations, "remove")

	addOp := func(valueFn func(itemHint string, removal bool) (extra any, err error)) error {
		if valueFn == nil {
			return nil
		}
		var itemHint string
		rev.Header(MetadataKeyItemHint, &itemHint)

		if rev.IsRemoval() {
			switch {
			case canRemove && len(itemHint) > 0:
				if remove, err := valueFn(itemHint, true); err == nil {
					u.Remove(meta.Key, remove)
				}
			case canSet && !canRemove:
				u.Set(meta.Key, nil)
			}
		} else {
			switch {
			case canEdit:
				if itemHint != "" {
					if v, err := valueFn(itemHint, false); err == nil {
						u.Edit(meta.Key, v)
						return nil
					}
				}
				v, err := valueFn("", false)
				if err != nil {
					return err
				}
				u.Add(meta.Key, v)
			case canAdd:
				v, err := valueFn("", false)
				if err != nil {
					return err
				}
				u.Add(meta.Key, v)
			case canSet:
				v, err := valueFn("", false)
				if err != nil {
					return err
				}
				u.Set(meta.Key, v)
			}
		}
		return nil
	}

	switch meta.Schema.Type {
	case "comments-page":
		visibility, visibilitySet, err := commentVisibilityFromRevision(rev)
		if err != nil {
			return err
		}
		properties := commentPropertiesFromRevision(rev)
		return addOp(func(itemHint string, removal bool) (any, error) {
			var id string
			if itemHint != "" {
				if comments, err := atlassian.CoerceViaJSONTo[*models.IssueCommentPageScheme](currentValue); err == nil && comments != nil {
					for _, comment := range comments.Comments {
						// we use the self URL to globally identify the comment because it contains the host, workitem ID and comment ID.
						if comment.Self == itemHint {
							id = comment.ID
							break
						}
					}
				}
				if id == "" {
					return nil, models.ErrNotFound
				}
			}
			if removal {
				if id != "" {
					// remove
					return &models.IssueCommentScheme{
						ID: id,
					}, nil
				}
				return nil, fmt.Errorf("could not find comment %q", itemHint)
			}
			var attribution string
			rev.Header(MetadataKeyAttribution, &attribution)
			applyAttribution := func(body *models.CommentNodeScheme) (*models.CommentNodeScheme, error) {
				if attribution == "" {
					return body, nil
				}
				return atlassian.ApplyAttribution(body, attribution)
			}
			for f, v := range content(FormatComment, FormatADF, FormatJiraWiki, messaging.FormatText) {
				// default to private property, unless there's metadata saying otherwise
				jsdPublic := false
				jsdPublicSet := rev.Header(MetadataKeyJSDPublic, &jsdPublic)
				switch f {
				case FormatComment:
					comment, err := atlassian.CoerceToCommentScheme(v)
					if err == nil {
						comment.ID = id
						if jsdPublicSet {
							comment.JSDPublic = jsdPublic
						}
						comment.Body, err = applyAttribution(comment.Body)
						if err != nil {
							return nil, err
						}
						return applyCommentExtensions(comment, visibility, visibilitySet, properties), nil
					}
				case FormatADF:
					body, err := atlassian.CoerceToCommentNode(v)
					if err == nil {
						body, err = applyAttribution(body)
						if err != nil {
							return nil, err
						}
						comment := &models.IssueCommentScheme{
							ID:        id,
							Body:      body,
							JSDPublic: jsdPublic,
						}
						return applyCommentExtensions(comment, visibility, visibilitySet, properties), nil
					}
				case FormatJiraWiki, messaging.FormatText:
					s, err := atlassian.CoerceToString(v, atlassian.MaxMultiLineTextLen)
					if err != nil {
						continue
					}
					body, err := atlassian.WikiMarkupToCommentNode(s)
					if err == nil {
						body, err = applyAttribution(body)
						if err != nil {
							return nil, err
						}
						comment := &models.IssueCommentScheme{
							ID:        id,
							Body:      body,
							JSDPublic: jsdPublic,
						}
						return applyCommentExtensions(comment, visibility, visibilitySet, properties), nil
					}
				}
			}
			return nil, fmt.Errorf("no expected content formats")
		})
	case "string":
		switch class {
		case "description", "environment", "com.atlassian.jira.plugin.system.customfieldtypes:textarea":
			return addOp(func(itemHint string, removal bool) (any, error) {
				for f, v := range content(FormatADF, FormatJiraWiki, messaging.FormatText) {
					switch f {
					case FormatADF:
						adf, err := atlassian.CoerceToCommentNode(v)
						if err == nil {
							return adf, nil
						}
					case FormatJiraWiki, messaging.FormatText:
						s, err := atlassian.CoerceToString(v, atlassian.MaxMultiLineTextLen)
						if err != nil {
							continue
						}
						adf, err := atlassian.WikiMarkupToCommentNode(s)
						if err == nil {
							return adf, nil
						}
					}
				}
				return nil, fmt.Errorf("no expected content formats")
			})
		default:
			return addOp(func(itemHint string, removal bool) (any, error) {
				for _, v := range content(messaging.FormatText) {
					str, err := atlassian.CoerceToString(v, atlassian.MaxSingleLineTextLen)
					if err == nil {
						return str, nil
					}
				}
				return nil, fmt.Errorf("no expected content formats")
			})
		}
	case "user":
		return addOp(func(itemHint string, removal bool) (any, error) {
			for _, v := range content(nativeFormat, messaging.FormatEmail, messaging.FormatToken, messaging.FormatText) {
				switch t := v.(type) {
				case *mail.Address:
					return &models.UserDetailScheme{
						EmailAddress: t.Address,
						DisplayName:  t.Name,
					}, nil
				case string:
					if t == "" {
						return map[string]any{
							"name":      nil,
							"accountId": nil,
						}, nil
					}
					if addr, err := mail.ParseAddress(t); err == nil {
						return &models.UserDetailScheme{
							EmailAddress: addr.Address,
							DisplayName:  addr.Name,
						}, nil
					}
				case map[string]any:
					return atlassian.CoerceViaJSONTo[*models.UserDetailScheme](t)
				case *models.UserDetailScheme:
					return t, nil
				}
			}
			return nil, fmt.Errorf("no expected content formats")
		})
	case "status":
		transitions, err := atlassian.CoerceViaJSONTo[[]*models.IssueTransitionScheme](meta.AllowedValues)
		if err != nil {
			return err
		}
		currentStatus, err := atlassian.CoerceViaJSONTo[*models.StatusScheme](currentValue)
		if err != nil {
			return err
		}
		// there are 3 cases:
		// 1. the current status is the same as the transition, i.e., a no-op
		// 2. the transition matches one of the allowed transitions
		// 3. there is no match

		setTransition := func(toName, toID, toDesc, name, id string) bool {
			if strings.EqualFold(currentStatus.Name, toName) ||
				strings.EqualFold(currentStatus.ID, toID) ||
				strings.EqualFold(currentStatus.Description, toDesc) {
				// no-op, already in this state
				return true
			}

			for _, t := range transitions {
				if strings.EqualFold(t.To.Name, toName) ||
					strings.EqualFold(t.To.ID, toID) ||
					strings.EqualFold(t.To.Description, toDesc) ||
					strings.EqualFold(t.Name, name) ||
					strings.EqualFold(t.ID, id) {
					// matched. Set the transition
					u.Transition = t
					return true
				}
			}
			return false
		}

		for _, v := range content(nativeFormat, messaging.FormatText) {
			switch t := v.(type) {
			case *models.StatusScheme:
				if setTransition(t.Name, "", "", "", "") ||
					setTransition("", t.ID, "", "", "") ||
					setTransition("", "", t.Description, "", "") {
					return nil
				}
			case *models.IssueTransitionScheme:
				if setTransition(t.To.Name, "", "", "", "") ||
					setTransition("", t.To.ID, "", "", "") ||
					setTransition("", "", t.To.Description, "", "") ||
					setTransition("", "", "", t.Name, "") ||
					setTransition("", "", "", "", t.ID) {
					return nil
				}
			case map[string]any:
				val := func(m map[string]any, k string) string {
					if v, ok := m[k].(string); ok {
						return v
					}
					return ""
				}

				// assume this is an IssueTransitionScheme
				if to, ok := t["to"].(map[string]any); ok {
					if setTransition(val(to, "name"), "", "", "", "") ||
						setTransition("", val(to, "id"), "", "", "") ||
						setTransition("", "", val(to, "description"), "", "") ||
						setTransition("", "", "", val(t, "name"), "") ||
						setTransition("", "", "", "", val(t, "id")) {
						return nil
					}
				} else {
					// assume StatusScheme
					if setTransition(val(t, "name"), "", "", "", "") ||
						setTransition("", val(t, "id"), "", "", "") ||
						setTransition("", "", val(t, "description"), "", "") {
						return nil
					}
				}
			case string:
				// unknown type, so check any of the values
				if setTransition(t, t, t, t, t) {
					return nil
				}
			}
		}
		// if we've reached here, then we either have an unknown type, or there was no transition found
		valid := make([]string, 0, len(transitions))
		for _, t := range transitions {
			valid = append(valid, t.Name)
		}
		return fmt.Errorf("could not find transition (valid: %s): %w", strings.Join(valid, ", "), ErrTransitionNotFound)
	case "RemoteWorkItemLink", "*RemoteWorkItemLink":
		// remote links can have several actions, we'll encode them as follows:
		// added - the object field will be non-nil
		// updated by globalID - object non-nil, globablID non-empty (create & update with a global ID is the same API call)
		// updated by linkID - object non-nil, ID non-empty
		// removed by globalID - object is nil, globalID is set
		// removed by linkID - object is nil, ID is set
		if rev.IsRemoval() {
			var globalID string
			if ok := rev.Header(MetadataKeyRemoteLinkGlobalID, &globalID); ok && globalID != "" {
				u.RemoteLinks = append(u.RemoteLinks, &models.RemoteLinkScheme{
					GlobalID: globalID,
				})
			}
			var itemHint string
			if ok := rev.Header(MetadataKeyItemHint, &itemHint); ok && itemHint != "" {
				// if it is a linkid, then we remove by id
				if id, err := strconv.Atoi(itemHint); err == nil {
					u.RemoteLinks = append(u.RemoteLinks, &models.RemoteLinkScheme{
						ID: id,
					})
				}
			}
			return nil // no itemHint, can't tell what to remove
		}
		for f, v := range content(FormatJiraRemoteLink, messaging.FormatURL) {
			switch f {
			case FormatJiraRemoteLink:
				if rl, err := atlassian.CoerceViaJSONTo[*models.RemoteLinkScheme](v); err == nil {
					u.RemoteLinks = append(u.RemoteLinks, rl)
					return nil
				}
			case messaging.FormatURL:
				if url, err := atlassian.CoerceToString(v, atlassian.MaxMultiLineTextLen); err == nil {
					u.RemoteLinks = append(u.RemoteLinks, &models.RemoteLinkScheme{
						Object: &models.RemoteLinkObjectScheme{
							URL: url,
						},
					})
					return nil
				}
			}
		}
		return fmt.Errorf("no expected content formats")
	default:
		// anything not handled specifically above will be handled like
		// a generic field.
		return addOp(func(itemHint string, removal bool) (any, error) {
			if removal {
				// if we're removing an item, then check the item hint against the allowed values
				// if we find one, we'll return it. Otherwise we'll ignore the removal.
				if itemHint == "" {
					return nil, nil
				}
				for _, av := range meta.AllowedValues {
					avids, _ := getStandardIDs(av)
					if !avids.Empty() {
						if strings.EqualFold(avids.ID, itemHint) || strings.EqualFold(avids.AccountID, itemHint) || strings.EqualFold(avids.Name, itemHint) || strings.EqualFold(avids.Value, itemHint) || strings.EqualFold(avids.DisplayName, itemHint) || strings.EqualFold(avids.Key, itemHint) {
							return av, nil
						}
					}
				}
				return nil, nil
			}

			// We'll loop over all of the content formats available and
			// see if we can match that to an allowed value.
			// If there aren't any allowed values, we'll just provide
			// the first format type.
			// We'll sort the formats so that the native format is first
			// and the text format is last, so we get most to least specialized.
			for _, v := range content(slices.SortedStableFunc(rev.ContentTypes(),
				func(e1, e2 string) int {
					if e1 == nativeFormat || e2 == messaging.FormatText {
						return -1
					}
					if e2 == nativeFormat || e1 == messaging.FormatText {
						return 1
					}
					return 0
				})...) {
				// getval is a helper fund that checks a single value against the allowed values.
				getval := func(v any) any {
					vcmp := reflect.ValueOf(v).Comparable()
					if len(meta.AllowedValues) == 0 {
						return v
					}
					// if we fail to get IDs we'll just have an empty ID struct
					ids, _ := getStandardIDs(v)

					for _, av := range meta.AllowedValues {
						avcmp := reflect.ValueOf(av).Comparable()
						if vcmp && avcmp && v == av {
							return av
						}
						avids, err := getStandardIDs(av)
						if err != nil || avids.Empty() {
							continue
						}

						if !u.matchEmptyIDs {
							if str, ok := v.(string); ok && avids.matchesAny(str) || !ok && avids.Matches(ids) {
								return av
							}
							continue
						}

						switch s := v.(type) {
						case string:
							if strings.EqualFold(avids.ID, s) || strings.EqualFold(avids.AccountID, s) || strings.EqualFold(avids.Name, s) || strings.EqualFold(avids.Value, s) || strings.EqualFold(avids.DisplayName, s) || strings.EqualFold(avids.Key, s) {
								return av
							}
						default:
							if ids.Empty() {
								return nil
							}
							if strings.EqualFold(ids.ID, avids.ID) || strings.EqualFold(ids.AccountID, avids.AccountID) || strings.EqualFold(ids.Name, avids.Name) || strings.EqualFold(ids.Value, avids.Value) || strings.EqualFold(ids.DisplayName, avids.DisplayName) || strings.EqualFold(ids.Key, avids.Key) {
								return av
							}

						}
					}
					return nil
				}

				rv := reflect.ValueOf(v)
				switch rv.Kind() {
				case reflect.Slice, reflect.Array:
					var result []any
					for i := 0; i < rv.Len(); i++ {
						if el := getval(rv.Index(i).Interface()); el != nil {
							result = append(result, el)
						}
					}
					// Only an empty list may clear the field.
					if len(result) > 0 || rv.Len() == 0 || u.matchEmptyIDs {
						return result, nil
					}
				default:
					if el := getval(v); el != nil {
						// If the field schema is an array type but the caller provided a
						// single value, wrap it so Jira receives an array as expected.
						if meta.Schema.Type == "array" {
							return []any{el}, nil
						}
						return el, nil
					}
				}
			}
			return nil, fmt.Errorf("no expected content formats")
		})
	}
}
