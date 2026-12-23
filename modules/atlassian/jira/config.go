// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"maps"
	"net/mail"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

type fieldChangeHistory struct {
	*models.IssueChangelogHistoryItemScheme
	changedAt time.Time
	changedBy *models.IssueChangelogAuthor
}

type config struct {
	FieldParticipation    []string
	PropertyParticipation []string
	PrivateComments       bool
	PublicRoles           []string
	Since                 *time.Time
	FailFast              bool

	WorkItem            *WorkItem
	Created             *time.Time
	Updated             *time.Time
	FieldsChanges       map[string][]fieldChangeHistory
	FieldsMetadata      map[string]*atlassian.WorkItemFieldMetadata
	FieldValues         map[string]any
	RenderedFieldValues map[string]any
	PropertyValues      map[string]any

	// serverBaseURL is set on the first standardMessagingOptions call and reused
	// for all subsequent calls within the same Read operation.
	serverBaseURL string

	// forWrite marks a config built for Write. A write's field participation
	// filters revisions rather than requesting data, so the fetch is driven by
	// writeFields, the fields the revisions touch.
	forWrite    bool
	writeFields []string
	// narrowFetch is set when the issue fetch is limited to the fields the
	// caller needs, which keeps unrequested payload out of workflow history.
	narrowFetch bool
}

func (cfg *config) FieldValue(fieldID string) any {
	if cfg.FieldValues == nil {
		return nil
	}
	return cfg.FieldValues[fieldID]
}

func (cfg *config) FieldName(fieldID string) string {
	if metadata, ok := cfg.FieldsMetadata[fieldID]; ok {
		return metadata.Name
	}
	return ""
}

func (cfg *config) RenderedFieldValue(fieldID string) any {
	if cfg.RenderedFieldValues == nil {
		return nil
	}
	return cfg.RenderedFieldValues[fieldID]
}

func (cfg *config) FieldSchema(fieldID string) *models.IssueFieldSchemaScheme {
	if metadata := cfg.FieldMetadata(fieldID); metadata != nil {
		return metadata.Schema
	}
	return nil
}

func (cfg *config) FieldMetadata(fieldID string) *atlassian.WorkItemFieldMetadata {
	if metadata, ok := cfg.FieldsMetadata[strings.ToLower(fieldID)]; ok {
		return metadata
	}
	return nil
}

func (cfg *config) FieldChanges(fieldID string) []fieldChangeHistory {
	if changes, ok := cfg.FieldsChanges[fieldID]; ok {
		if cfg.Since == nil {
			return changes
		}
		var span []fieldChangeHistory
		for _, c := range changes {
			if c.changedAt.After(*cfg.Since) {
				span = append(span, c)
			}
		}
		return span
	}
	return nil
}

func (cfg *config) FieldText(ctx workflow.Context, fieldID string) string {
	fieldValue := cfg.FieldValue(fieldID)
	fieldChanges := cfg.FieldChanges(fieldID)
	fieldSchema := cfg.FieldSchema(fieldID)

	fromType := func(v any) string {
		switch value := v.(type) {
		case *models.UserDetailScheme:
			return (&mail.Address{
				Address: value.EmailAddress,
				Name:    value.DisplayName,
			}).String()
		default:
			return ""
		}
	}
	str := fromType(fieldValue)
	// try to get the text from the rendered field
	rendered := cfg.RenderedFieldValue(fieldID)
	if s, ok := rendered.(string); ok {
		// s contains the HTML representation of the field value
		// we'll convert that to text and use it as the string
		// representation of the field value
		if txtres, err := executeHtmlToText(ctx, s); err == nil {
			str = txtres.Text
		}
	}
	// try to get it from the last changelog entry
	if str == "" && len(fieldChanges) > 0 {
		to := fieldChanges[len(fieldChanges)-1].ToString
		if to != nil {
			str = *to
		}
	}

	// if this is a list type field, then try to extract values
	if str == "" && fieldSchema != nil && fieldSchema.Type == "array" {
		rv := reflect.ValueOf(fieldValue)
		if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			var vals []string
			for i := 0; i < rv.Len(); i++ {
				istr := fromType(rv.Index(i).Interface())
				if istr != "" {
					vals = append(vals, istr)
				}
			}
			if len(vals) > 0 {
				str = strings.Join(vals, ", ")
			}
		}
	}
	// fallback to the stringified value
	if str == "" {
		str = fmt.Sprint(fieldValue)
	}
	return str
}

func (cfg *config) FieldUpdatedAt(fieldID string) time.Time {
	fieldChanges := cfg.FieldChanges(fieldID)
	fieldUpdatedAt := *cfg.Created
	if len(fieldChanges) > 0 {
		fieldUpdatedAt = fieldChanges[len(fieldChanges)-1].changedAt
	}
	return fieldUpdatedAt
}

func (cfg *config) FieldShouldApply(fieldID string) bool {
	if cfg.FieldMetadata(fieldID) == nil {
		return false
	}
	fieldAliases := []string{fieldID, cfg.FieldName(fieldID)}
	all := true
	// walk the field list backwards so that last one wins, e.g., { "-field","field" } will include field.
	for i := len(cfg.FieldParticipation) - 1; i >= 0; i-- {
		filter := cfg.FieldParticipation[i]
		if !strings.HasPrefix(filter, "-") {
			// by default, we return all fields.
			// but, if the field list has a positive matcher
			// then we only want to include the fields specified.
			// e.g., field1, -field2 means field1, not every field.
			all = false
		}
		switch filter {
		case "*all":
			// *all means all fields
			return true
		case "*navigable":
			// *we can't tell the difference between navigable and all here, so we'll
			// pretend this is just an alias for *all.
			return true
		case "-*all":
			return false
		case "-*navigable":
			return false
		default:
			if slices.ContainsFunc(fieldAliases, func(f string) bool {
				return strings.EqualFold(f, filter)
			}) {
				return true
			}
			if slices.ContainsFunc(fieldAliases, func(f string) bool {
				return strings.EqualFold("-"+f, filter)
			}) {
				return false
			}
		}
	}
	return all
}

func (cfg *config) PropertyShouldApply(name string) bool {
	return propertyMatches(name, cfg.PropertyParticipation)
}

// Free-standing form of PropertyShouldApply for activities that hold the
// participation list without a full *config.
func propertyMatches(name string, participation []string) bool {
	// walk the field list backwards so that last one wins, e.g., { "-field","field" } will include field.
	for i := len(participation) - 1; i >= 0; i-- {
		filter := participation[i]
		switch filter {
		case "*all":
			// *all means all fields
			return true
		case "*navigable":
			// *we can't tell the difference between navigable and all here, so we'll
			// pretend this is just an alias for *all.
			return true
		case "-*all":
			return false
		case "-*navigable":
			return false
		default:
			if strings.EqualFold(name, filter) {
				return true
			}
			if strings.EqualFold("-"+name, filter) {
				return false
			}
		}
	}
	// if there are no filters, then exclude by default.
	return false
}

func newConfigForCreate(ctx workflow.Context, connectionName, project, issuetype string, options ...ConfigOption) (*config, error) {
	cfg := &config{}
	for _, o := range options {
		o(cfg)
	}
	conn := &Connection{Name: connectionName}
	result, err := conn.executeGetSpace(ctx, project)
	if err != nil {
		return nil, err
	}

	var workType *models.IssueTypeScheme
	for _, wt := range result.Space.IssueTypes {
		if strings.EqualFold(issuetype, wt.ID) ||
			strings.EqualFold(issuetype, wt.Name) {
			workType = wt
			break
		}
	}
	if workType == nil {
		return nil, fmt.Errorf("could not find work type %q", issuetype)
	}

	createmeta, err := getAllCreateMeta(ctx, conn, result.Space.ID, workType.ID)
	if err != nil {
		return nil, err
	}

	cfg.FieldsMetadata = make(map[string]*atlassian.WorkItemFieldMetadata)
	for _, md := range createmeta {
		// V2 responses omit "key", only providing "fieldId".
		if md.Key == "" {
			md.Key = md.FieldID
		}
		if md.FieldID == "issuetype" {
			// make sure we can set the issuetype during create
			if len(md.Operations) == 0 {
				md.Operations = append(md.Operations, "set")
			}
		}
		cfg.FieldsMetadata[strings.ToLower(md.Key)] = md
		cfg.FieldsMetadata[strings.ToLower(md.Name)] = md
	}

	// createmeta omits comment, but processRevisions hoists comment ops out of
	// the issue create payload and posts them to /issue/{key}/comment after the
	// issue exists. Synthesize the metadata so revisions reach AddRevision.
	if _, ok := cfg.FieldsMetadata["comment"]; !ok {
		cfg.FieldsMetadata["comment"] = &atlassian.WorkItemFieldMetadata{
			Name: "Comment",
			Key:  "comment",
			Schema: &models.IssueFieldSchemaScheme{
				Type:   "comments-page",
				System: "comment",
			},
			Operations: []string{"add", "edit", "remove"},
		}
	}

	cfg.WorkItem = &WorkItem{
		ConnectionName: connectionName,
		ProjectTypeKey: result.Space.ProjectTypeKey,
	}

	return cfg, nil
}

func newConfigFromWorkItem(ctx workflow.Context, workitem *WorkItem, options ...ConfigOption) (*config, error) {
	cfg := &config{
		WorkItem: workitem,
	}
	for _, o := range options {
		o(cfg)
	}
	cfg.narrowFetch = narrowIssueFetch(ctx)
	if cfg.narrowFetch && !cfg.forWrite && !namesFields(cfg.FieldParticipation) {
		cfg.FieldParticipation = append(slices.Clone(defaultReadFields), cfg.FieldParticipation...)
	}
	if cfg.FieldsChanges == nil {
		// Version gate: workflows recorded before this change always fetched the
		// changelog. Skip only for new executions to avoid replay non-determinism.
		skipChangelog := !cfg.needsChangelog() &&
			workflow.GetVersion(ctx, "jira-read-skip-changelog", workflow.DefaultVersion, 1) == 1
		if cfg.narrowFetch && cfg.forWrite {
			// Writes never consult field history.
			skipChangelog = true
		}
		if !skipChangelog {
			changelogs, err := getAllChangeLogs(ctx, cfg.WorkItem)
			if err != nil {
				return nil, err
			}

			cfg.FieldsChanges = make(map[string][]fieldChangeHistory)
			for _, hist := range changelogs {
				// created comes in as a string, make it a date time
				// nolint:shadow
				created, err := time.Parse(models.TimeFormat, hist.Created)
				if err != nil {
					continue
				}
				for _, item := range hist.Items {
					key := item.FieldID
					if key == "comment" {
						continue
					}
					if key == "" && item.Field != "" {
						key = "*" + item.Field
					}

					cfg.FieldsChanges[key] = append(cfg.FieldsChanges[key],
						fieldChangeHistory{
							IssueChangelogHistoryItemScheme: item,
							changedAt:                       created,
							changedBy:                       hist.Author,
						})
				}
			}
		} else {
			cfg.FieldsChanges = make(map[string][]fieldChangeHistory)
		}
	}
	if cfg.FieldValues == nil {
		// there are 2 posibilties:
		// 1. The observation interval goes back to when the ticket was created.
		//      - Here, we will get all fields
		//      - If there is a field list, then we'll use it
		// 2. The interval is sometime after creation.
		//      - We'll only get the fields that were included in the changelog.
		//      - If there is a field list, we'll apply it to the changelog field list.

		// The GET issue response includes up to 5,000 of the most recent comments
		// in ascending creation order (see Atlassian deprecation notice:
		// https://community.developer.atlassian.com/t/deprecation-notice-limiting-the-number-of-comments-returned-by-get-issue-rest-api-and-issue-deleted-events/42138).
		// When comments are requested, we include them in this call so that
		// collectCommentRevisions can use them directly instead of making
		// separate paginated IssueCommentGets calls. When comments are not
		// requested, we exclude them to avoid the payload overhead.
		// Version gate: including comments in the field fetch changes the activity
		// payload. Only include for new executions.
		includeComments := cfg.fieldRequested("comment") &&
			workflow.GetVersion(ctx, "jira-read-inline-comments", workflow.DefaultVersion, 1) == 1
		if cfg.narrowFetch && cfg.forWrite {
			// Comment adds don't need the existing comments; edits and
			// removals fetch them on demand in processRevisions.
			includeComments = false
		}
		allFields := []string{"*all", "attachment", "created", "updated", "project", "issuetype"}
		if !includeComments {
			allFields = append(allFields, "-comment")
		}
		properties := cfg.PropertyParticipation

		// The fields parameter only accepts field IDs, while scripts may name
		// fields by display name. A narrow fetch is only kept when Jira
		// recognized every requested field; otherwise fall back to fetching
		// all fields and filtering by name or ID afterwards.
		var requested []string
		narrowed := false
		if cfg.narrowFetch {
			requested, narrowed = cfg.requestedFields()
		}
		fields := allFields
		if narrowed {
			fields = narrowFetchFields(requested, includeComments, cfg.forWrite)
		}
		result, err := cfg.WorkItem.executeWorkItemGet(ctx, fields, properties)
		if err != nil {
			return nil, err
		}
		if unresolved := unresolvedFields(requested, result.FieldMap); narrowed && len(unresolved) > 0 {
			workflow.GetLogger(ctx).Warn("jira fields not recognized as field IDs; fetching all fields to resolve them by name",
				"workItem", cfg.WorkItem.Key, "fields", unresolved)
			result, err = cfg.WorkItem.executeWorkItemGet(ctx, allFields, properties)
			if err != nil {
				return nil, err
			}
		}
		for fieldID, fieldValue := range wfutil.Iterate(result.FieldMap.Fields) {
			fieldChanges := cfg.FieldChanges(fieldID)
			if len(fieldChanges) == 0 {
				// exclude any empty fields that don't have a changelog entry
				// these are fields that haven't been set.
				frv := reflect.ValueOf(fieldValue)
				switch frv.Kind() {
				case reflect.Map, reflect.Array, reflect.Slice:
					if frv.Len() == 0 {
						delete(result.FieldMap.Fields, fieldID)
						continue
					}
				default:
					if fieldValue == nil {
						delete(result.FieldMap.Fields, fieldID)
						continue
					}
					if frv.IsZero() {
						delete(result.FieldMap.Fields, fieldID)
						continue
					}
				}
			}

			if errmap, ok := fieldValue.(map[string]any); ok && errmap["errorMessage"] != nil && errmap["i18nErrorMessage"] != nil {
				// we got a field error that we'll ignore, usually a permissions issue, like:
				//    {
				//     "errorMessage": "You don't have permission to access this service project.",
				//     "i18nErrorMessage": {
				//         "i18nKey": "sd.jsm.agent.servicedesk.error.project.nopermission",
				//         "parameters": []
				//     }
				delete(result.FieldMap.Fields, fieldID)
				delete(result.FieldMap.EditMeta.Fields, fieldID)
				// without a schema, a read that names the field won't report it as empty.
				delete(result.FieldMap.Schema, fieldID)
				continue
			}
			// the changelog should be sorted, but we'll make sure.
			slices.SortStableFunc(cfg.FieldChanges(fieldID), func(a, b fieldChangeHistory) int {
				return a.changedAt.Compare(b.changedAt)
			})
		}
		if cfg.Created == nil {
			created, _ := atlassian.CoerceToDateTime(result.FieldMap.Fields["created"])
			cfg.Created = &created
		}
		if cfg.Updated == nil {
			updated, _ := atlassian.CoerceToDateTime(result.FieldMap.Fields["updated"])
			cfg.Updated = &updated
		}

		// we'll treat these as meta properties, so we won't include them as mutations.
		delete(result.FieldMap.Fields, "created")
		delete(result.FieldMap.Fields, "updated")
		cfg.FieldValues = result.FieldMap.Fields
		cfg.FieldsMetadata = make(map[string]*atlassian.WorkItemFieldMetadata)
		if !cfg.forWrite {
			cfg.describeNamedFields(ctx, result.FieldMap)
		}

		if _, ok := result.FieldMap.EditMeta.Fields["comment"]; !ok {
			// comment metadata probably won't be available, it
			// is often not included. So we'll add it here.
			result.FieldMap.EditMeta.Fields["comment"] = &atlassian.WorkItemFieldMetadata{
				Name: "Comment",
				Key:  "comment",
				Schema: &models.IssueFieldSchemaScheme{
					Type:   "comments-page",
					System: "comment",
				},
				Operations: []string{"add", "edit", "remove"},
			}
		}
		// remote links aren't really fields, but it's convenient to treat them as such
		result.FieldMap.EditMeta.Fields["RemoteWorkItemLink"] = &atlassian.WorkItemFieldMetadata{
			Name: "RemoteWorkItemLink",
			Key:  "RemoteWorkItemLink",
			Schema: &models.IssueFieldSchemaScheme{
				Type:   "*RemoteWorkItemLink",
				System: "RemoteWorkItemLink",
			},
			Operations: []string{"add", "remove", "set"},
		}

		// status doesn't appear in editmeta. We want to be able to see the available transitions
		// though. So, make those the allowed values.
		result.FieldMap.EditMeta.Fields["status"] = &atlassian.WorkItemFieldMetadata{
			Name: "status",
			Key:  "status",
			Schema: &models.IssueFieldSchemaScheme{
				Type:   "status",
				System: "status",
			},
			AllowedValues: func() []any {
				dst := make([]any, 0, len(result.FieldMap.Transitions))
				for _, el := range result.FieldMap.Transitions {
					dst = append(dst, el)
				}
				return dst
			}(),
		}

		//  duplicate entries in the field meta map so field names and IDs can be used to index field metadata.
		fieldIDs := make(map[string]*atlassian.WorkItemFieldMetadata)
		fieldNames := make(map[string]string)
		for k, v := range wfutil.Iterate(result.FieldMap.EditMeta.Fields) {
			// Jira's editmeta keys fields by ID, but the inline metadata
			// object may not carry "key" (only "fieldId"). Backfill from
			// the map key, then FieldID, so downstream code that routes by
			// meta.Key has something to work with.
			if v.Key == "" {
				v.Key = k
			}
			if v.Key == "" {
				v.Key = v.FieldID
			}
			fieldIDs[strings.ToLower(v.Key)] = v
			fieldNames[strings.ToLower(v.Name)] = v.Key
		}
		for name, id := range wfutil.Iterate(fieldNames) {
			cfg.FieldsMetadata[name] = fieldIDs[id]
		}
		for k, v := range wfutil.Iterate(fieldIDs) {
			cfg.FieldsMetadata[k] = v
		}

		cfg.RenderedFieldValues = result.FieldMap.RenderedFields
		cfg.PropertyValues = result.FieldMap.Properties
		next := &WorkItem{
			ConnectionName: cfg.WorkItem.ConnectionName,
			Key:            result.FieldMap.Key,
			ID:             result.FieldMap.ID,
			Self:           result.FieldMap.Self,
			PublicRoles:    cfg.WorkItem.PublicRoles,
		}
		if prj, err := atlassian.CoerceViaJSONTo[*models.ProjectScheme](result.FieldMap.Fields["project"]); err == nil && prj != nil {
			next.ProjectTypeKey = prj.ProjectTypeKey
		}
		cfg.WorkItem = next
	}
	return cfg, nil
}

// describeNamedFields adds the fields a read names to the edit metadata. Jira leaves
// out the ones that can't be edited, on closed work items for example, but their
// values still can be read. Wildcards don't add any, so copying every field from
// one work item to another doesn't carry over things like its project.
func (cfg *config) describeNamedFields(ctx workflow.Context, item *atlassian.WorkItemScheme) {
	if item.EditMeta == nil {
		item.EditMeta = &atlassian.WorkItemEditMeta{}
	}
	if item.EditMeta.Fields == nil {
		item.EditMeta.Fields = make(map[string]*atlassian.WorkItemFieldMetadata)
	}
	missing := make(map[string]*atlassian.WorkItemFieldMetadata)
	for id, name := range wfutil.Iterate(item.Names) {
		named := slices.ContainsFunc(cfg.FieldParticipation, func(f string) bool {
			return strings.EqualFold(f, id) || strings.EqualFold(f, name)
		})
		if named && item.EditMeta.Fields[id] == nil && item.Schema[id] != nil {
			missing[id] = &atlassian.WorkItemFieldMetadata{Key: id, Name: name, Schema: item.Schema[id]}
		}
	}
	// Rendering a field can run an activity that recorded histories don't have.
	if len(missing) > 0 && workflow.GetVersion(ctx, "jira-read-off-screen-fields", workflow.DefaultVersion, 1) == 1 {
		maps.Copy(item.EditMeta.Fields, missing)
	}
}

type ConfigOption func(opts *config)

// WithFieldParticipation lists the fields to include, by ID or display name.
// Precede a name with "-" to exclude it; the last matching entry wins. For a
// read, an empty list means status and summary and ["*all"] means every
// field. Exclusions on their own apply to that default, so ["-summary"] reads
// status only; use ["*all", "-comment"] to read everything but comments. "*all"
// covers the fields on the edit screen; name any other field to read it, except
// created, updated and issue links. For a write, the list filters revisions and
// defaults to all of them.
func WithFieldParticipation(fields []string) ConfigOption {
	return func(opts *config) {
		opts.FieldParticipation = append(opts.FieldParticipation, fields...)
	}
}

func WithPropertyParticipation(properties []string) ConfigOption {
	return func(opts *config) {
		opts.PropertyParticipation = append(opts.PropertyParticipation, properties...)
	}
}

func SetPrivateComments(allowed bool) ConfigOption {
	return func(opts *config) {
		opts.PrivateComments = allowed
	}
}

func WithPublicRoles(roles []string) ConfigOption {
	return func(opts *config) {
		opts.PublicRoles = roles
	}
}

func SetSince(since time.Time) ConfigOption {
	return func(opts *config) {
		opts.Since = &since
	}
}

// forWrite builds the config for writing revisions, fetching only the
// fields those revisions touch.
func forWrite(revisions []*messaging.Revision) ConfigOption {
	return func(opts *config) {
		opts.forWrite = true
		opts.writeFields = nil
		for _, rev := range revisions {
			if rev.Element() == messaging.ElementMetadata {
				continue
			}
			if id := fieldIDForRevision(rev); id != "" && !slices.Contains(opts.writeFields, id) {
				opts.writeFields = append(opts.writeFields, id)
			}
		}
	}
}

func SetFailFast(failFast bool) ConfigOption {
	return func(opts *config) {
		opts.FailFast = failFast
	}
}

// fieldRequested returns true if the given field name appears as a positive
// entry in FieldParticipation, or if a wildcard (*all, *navigable) is present.
func (cfg *config) fieldRequested(name string) bool {
	lower := strings.ToLower(name)
	for i := len(cfg.FieldParticipation) - 1; i >= 0; i-- {
		f := strings.ToLower(cfg.FieldParticipation[i])
		if f == lower {
			return true
		}
		if f == "-"+lower {
			return false
		}
		if f == "*all" || f == "*navigable" {
			return true
		}
		if f == "-*all" || f == "-*navigable" {
			return false
		}
	}
	return false
}

// defaultReadFields are read when the caller names no fields. Comments are
// left out because they dominate the payload; callers that need them ask.
var defaultReadFields = []string{"status", "summary"}

// narrowIssueFetch gates fetching only the fields a read or write needs.
// Workflows recorded before it fetched every field, and passed *all for a
// read without a field list.
func narrowIssueFetch(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, "jira-narrow-issue-fetch", workflow.DefaultVersion, 1) == 1
}

// starlarkReadFields applies the Starlark read binding's default when the
// script omits fields. Recorded histories passed *all.
func starlarkReadFields(ctx workflow.Context, fields []string) []string {
	if fields == nil && !narrowIssueFetch(ctx) {
		return []string{"*all"}
	}
	return fields
}

// namesFields reports whether a participation list says which fields it
// wants, either by including some or by excluding all of them.
func namesFields(participation []string) bool {
	for _, f := range participation {
		switch strings.ToLower(f) {
		case "-*all", "-*navigable":
			return true
		default:
			if !strings.HasPrefix(f, "-") {
				return true
			}
		}
	}
	return false
}

// requestedFields returns the fields the issue fetch needs. ok is false when
// the caller asked for every field with *all or *navigable.
func (cfg *config) requestedFields() (fields []string, ok bool) {
	if cfg.forWrite {
		return cfg.writeFields, true
	}
	for _, f := range cfg.FieldParticipation {
		switch strings.ToLower(f) {
		case "*all", "*navigable":
			return nil, false
		default:
			if !strings.HasPrefix(f, "-") {
				fields = append(fields, f)
			}
		}
	}
	return fields, true
}

// syntheticFields are not issue fields. Comments are fetched separately when
// not inline, remote links are fabricated by newConfigFromWorkItem, and issue
// links come from the changelog, so these are never sent to or resolved
// against Jira's fields parameter.
var syntheticFields = []string{"comment", "remoteworkitemlink", "link", "remoteissuelink"}

func narrowFetchFields(requested []string, includeComments, forWrite bool) []string {
	fields := []string{"created", "updated", "project", "issuetype"}
	for _, f := range requested {
		lower := strings.ToLower(f)
		if lower == "comment" {
			if includeComments {
				fields = append(fields, "comment")
			}
			if !forWrite {
				// Comment media nodes resolve against the attachment field.
				fields = append(fields, "attachment")
			}
			continue
		}
		if !slices.Contains(syntheticFields, lower) {
			fields = append(fields, f)
		}
	}
	return fields
}

// unresolvedFields returns the requested fields a narrow fetch didn't return,
// by ID or by display name. Only returned fields count: names and edit
// metadata can describe fields whose values weren't fetched.
func unresolvedFields(requested []string, item *atlassian.WorkItemScheme) []string {
	known := make(map[string]bool)
	for id := range wfutil.Iterate(item.Fields) {
		known[strings.ToLower(id)] = true
		if name, ok := item.Names[id]; ok {
			known[strings.ToLower(name)] = true
		}
	}
	var unresolved []string
	for _, f := range requested {
		lower := strings.ToLower(f)
		if !slices.Contains(syntheticFields, lower) && !known[lower] {
			unresolved = append(unresolved, f)
		}
	}
	return unresolved
}

// needsChangelog returns true if the changelog must be fetched for this config.
// The changelog is only needed when tracking changes over time (since is set)
// or when the field list includes link types that can only be read from the changelog.
func (cfg *config) needsChangelog() bool {
	if cfg.Since != nil && !cfg.Since.IsZero() {
		return true
	}
	// Walk backwards (last wins) to check if link fields would be included,
	// matching the precedence logic in FieldShouldApply.
	for i := len(cfg.FieldParticipation) - 1; i >= 0; i-- {
		switch strings.ToLower(cfg.FieldParticipation[i]) {
		case "*all", "*navigable", "link", "remoteworkitemlink", "remoteissuelink":
			return true
		case "-*all", "-*navigable", "-link", "-remoteworkitemlink", "-remoteissuelink":
			return false
		}
	}
	return false
}

// WithServerBaseURL injects a pre-resolved JIRA server base URL into read config,
// bypassing the lazy serverinfo activity call in standardMessagingOptions.
// Callers that batch many WorkItem.Read operations should resolve the URL once
// (e.g. via Connection.ServerInfo) and pass this option on each read.
func WithServerBaseURL(baseURL string) ConfigOption {
	return func(cfg *config) {
		cfg.serverBaseURL = baseURL
	}
}
