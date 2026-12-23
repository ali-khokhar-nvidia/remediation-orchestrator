// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestCommentSyncUploadsOnlyReferencedAttachments(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(_ context.Context, args mediaIDArgs) (*mediaIDResult, error) {
		return &mediaIDResult{ID: args.MediaURL}, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityMediaID})
	var uploaded []string
	env.RegisterActivityWithOptions(func(_ context.Context, args workItemAttachArgs) (*workItemAttachResult, error) {
		uploaded = append(uploaded, args.File.Name)
		return &workItemAttachResult{ID: args.File.Name, Content: "destination-" + args.File.Name, MimeType: "image/png"}, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemAttach})
	var addedComments []*models.IssueCommentScheme
	env.RegisterActivityWithOptions(func(_ context.Context, args workItemCommentAddArgs) (*workItemCommentAddResult, error) {
		comment, err := atlassian.CoerceViaJSONTo[*models.IssueCommentScheme](args.Comment)
		if err != nil {
			return nil, err
		}
		addedComments = append(addedComments, comment)
		return &workItemCommentAddResult{}, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemCommentAdd})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		since := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		metadata := &atlassian.WorkItemFieldMetadata{
			Key: "comment", Name: "Comment",
			Schema:     &models.IssueFieldSchemaScheme{System: "comment", Type: "comments-page"},
			Operations: []string{"add"},
		}
		makeComment := func(id string, minute int, public bool) *atlassian.WorkItemCommentScheme {
			timestamp := since.Add(time.Duration(minute) * time.Minute).Format(models.TimeFormat)
			return &atlassian.WorkItemCommentScheme{
				IssueCommentScheme: models.IssueCommentScheme{
					ID: id, Created: timestamp, Updated: timestamp,
					Author: &models.UserScheme{}, UpdateAuthor: &models.UserScheme{},
					Body: &models.CommentNodeScheme{Type: "doc", Version: 1, Content: []*models.CommentNodeScheme{
						{Type: "mediaSingle", Content: []*models.CommentNodeScheme{
							{Type: "media", Attrs: map[string]any{"type": "file", "id": id}},
						}},
					}},
				},
				JSDPublic: &public,
			}
		}
		cfg := &config{
			WorkItem: &WorkItem{Key: "SRC-1", ConnectionName: "source"}, Since: &since,
			FieldParticipation: []string{"comment"}, serverBaseURL: "https://source.example.com",
			FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{"comment": metadata},
			FieldValues: map[string]any{
				"comment": &atlassian.WorkItemCommentPageScheme{Comments: []*atlassian.WorkItemCommentScheme{
					makeComment("A", 1, true), makeComment("B", 2, true), makeComment("C", 3, false),
				}},
				"attachment": []*models.IssueAttachmentScheme{
					{Filename: "A", Content: "A"}, {Filename: "B", Content: "B"}, {Filename: "C", Content: "C"},
				},
			},
		}
		var revs []*messaging.Revision
		for rev, err := range collectCommentRevisions(ctx, cfg) {
			if err != nil {
				return err
			}
			revs = append(revs, rev)
		}
		if len(revs) != 2 {
			return fmt.Errorf("got %d public comments, want 2", len(revs))
		}
		for i, id := range []string{"A", "B"} {
			var mapping map[string]*scriptrt.File
			if !revs[i].Header(MetadataKeyMediaIDMapping, &mapping) {
				return fmt.Errorf("comment %s has no media mapping", id)
			}
			if len(mapping) != 1 {
				t.Errorf("comment %s mapping = %v, want only %s", id, mapping, id)
			}
			file := mapping[id]
			if file == nil || file.FileSourceInternalID != id || file.FileSource != "jira:source" {
				return fmt.Errorf("comment %s file = %+v, want its original source reference", id, file)
			}
		}

		// Seeding copies only the latest public comment; its mapping must not
		// carry files from unselected comments, including filtered private notes.
		var mapping map[string]*scriptrt.File
		if !revs[1].Header(MetadataKeyMediaIDMapping, &mapping) {
			return fmt.Errorf("seed comment has no media mapping")
		}
		flattened := make(map[string]any)
		for key, value := range mapping {
			flattened[key] = value
		}
		content, ok := revs[1].Content(FormatComment)
		if !ok {
			return fmt.Errorf("seed comment has no native content")
		}
		outgoing := messaging.Comment(
			messaging.SetContent(FormatComment, content),
			messaging.SetHeader(MetadataKeyMediaIDMapping, flattened),
			messaging.SetHeader(MetadataKeyJSDPublic, true),
		)
		destination := &config{
			WorkItem:       &WorkItem{Key: "DST-1", ID: "1", ConnectionName: "destination"},
			FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{"comment": metadata},
			FieldValues:    map[string]any{"comment": &atlassian.WorkItemCommentPageScheme{}},
		}
		_, err := processRevisions(ctx, destination, []*messaging.Revision{outgoing})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(uploaded, []string{"B"}) {
		t.Errorf("seed of public comment B uploaded %v, want only [B]", uploaded)
	}
	if len(addedComments) != 1 {
		t.Fatalf("added %d comments, want 1", len(addedComments))
	}
	if ids := commentNodeMediaIDs(addedComments[0].Body); !slices.Equal(ids, []string{"destination-B"}) {
		t.Errorf("destination comment media = %v, want [destination-B]", ids)
	}
	visitCommentMediaNodes(addedComments[0].Body, func(n *models.CommentNodeScheme) {
		// The ADF media schema rejects mimeType even though the upload returns it.
		if value, ok := n.Attrs["mimeType"]; ok {
			t.Errorf("destination media contains invalid mimeType attribute: %v", value)
		}
	})
}

func TestCollectCommentRevisionsSinceBoundary(t *testing.T) {
	since := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	edited := since.Add(2 * time.Minute)
	tests := []struct {
		name          string
		created       time.Time
		updated       time.Time
		wantTimestamp *time.Time
	}{
		{name: "created at since and edited later reports the edit", created: since, updated: edited, wantTimestamp: &edited},
		{name: "created at since and never edited is already read", created: since, updated: since},
		{name: "created after since reports creation", created: edited, updated: edited, wantTimestamp: &edited},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				cfg := &config{
					WorkItem: &WorkItem{Key: "SRC-1", ConnectionName: "source"}, Since: &since,
					FieldParticipation: []string{"comment"}, serverBaseURL: "https://source.example.com",
					FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{"comment": {
						Key: "comment", Name: "Comment",
						Schema: &models.IssueFieldSchemaScheme{System: "comment", Type: "comments-page"},
					}},
					FieldValues: map[string]any{
						"comment": &atlassian.WorkItemCommentPageScheme{Comments: []*atlassian.WorkItemCommentScheme{{
							IssueCommentScheme: models.IssueCommentScheme{
								ID: "A", Created: tt.created.Format(models.TimeFormat), Updated: tt.updated.Format(models.TimeFormat),
								Author: &models.UserScheme{}, UpdateAuthor: &models.UserScheme{},
								Body: &models.CommentNodeScheme{Type: "doc", Version: 1},
							},
						}}},
					},
				}
				var revs []*messaging.Revision
				for rev, err := range collectCommentRevisions(ctx, cfg) {
					if err != nil {
						return err
					}
					revs = append(revs, rev)
				}
				if tt.wantTimestamp == nil {
					if len(revs) != 0 {
						return fmt.Errorf("got %d revisions, want 0", len(revs))
					}
					return nil
				}
				if len(revs) != 1 {
					return fmt.Errorf("got %d revisions, want 1", len(revs))
				}
				var got time.Time
				if !revs[0].Header(messaging.HeaderTimestamp, &got) {
					return fmt.Errorf("revision has no timestamp")
				}
				if !got.Equal(*tt.wantTimestamp) {
					return fmt.Errorf("timestamp = %v, want %v", got, *tt.wantTimestamp)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// projectKey on a wi must derive from wi.Key — there's no separate stored
// project key after D1. JQL injection in wi.space() relies on this.
func TestWorkItemProjectKey(t *testing.T) {
	tests := []struct {
		key  string
		want string
	}{
		{key: "DEMO-335", want: "DEMO"},
		{key: "SPC-1", want: "SPC"},
		{key: "", want: ""},
		{key: "no-dash", want: "no"},
	}
	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			wi := &WorkItem{Key: tt.key}
			if got := wi.projectKey(); got != tt.want {
				t.Errorf("projectKey=%q, want %q", got, tt.want)
			}
		})
	}
}

// Polymorphic dispatch on ProjectTypeKey — JSM wis expose request_type,
// software/business wis expose work_type. Pinning both presence and absence
// keeps the type-driven naming honest.
func TestWorkItemPolymorphicTypeAttr(t *testing.T) {
	cases := []struct {
		typeKey         string
		wantWorkType    bool
		wantRequestType bool
	}{
		{typeKey: "software", wantWorkType: true, wantRequestType: false},
		{typeKey: "business", wantWorkType: true, wantRequestType: false},
		{typeKey: "service_desk", wantWorkType: false, wantRequestType: true},
		{typeKey: "", wantWorkType: true, wantRequestType: false},
	}
	for _, c := range cases {
		t.Run(c.typeKey, func(t *testing.T) {
			wi := &WorkItem{Key: "DEMO-335", ProjectTypeKey: c.typeKey}
			attrs := wi.Attrs()
			if _, ok := attrs["work_type"]; ok != c.wantWorkType {
				t.Errorf("work_type present=%v, want %v", ok, c.wantWorkType)
			}
			if _, ok := attrs["request_type"]; ok != c.wantRequestType {
				t.Errorf("request_type present=%v, want %v", ok, c.wantRequestType)
			}
			if _, ok := attrs["space"]; !ok {
				t.Errorf("space attr missing")
			}
		})
	}
}

func TestParseCommentSelfURL(t *testing.T) {
	tests := []struct {
		name        string
		raw         string
		wantOK      bool
		wantHost    string
		wantIssue   string
		wantComment string
	}{
		{
			name:        "v3 by issue id",
			raw:         "https://jira.example.com/rest/api/3/issue/12345/comment/678",
			wantOK:      true,
			wantHost:    "jira.example.com",
			wantIssue:   "12345",
			wantComment: "678",
		},
		{
			name:        "v2 by issue key",
			raw:         "https://jira.example.com/rest/api/2/issue/DEMO-335/comment/9001",
			wantOK:      true,
			wantHost:    "jira.example.com",
			wantIssue:   "DEMO-335",
			wantComment: "9001",
		},
		{name: "browse url is not a comment self url", raw: "https://jira.example.com/browse/DEMO-335"},
		{name: "missing comment segment", raw: "https://jira.example.com/rest/api/3/issue/DEMO-335"},
		{name: "empty input", raw: ""},
		{name: "wrong path layout", raw: "https://jira.example.com/api/3/issue/X/comment/1"},
		{name: "trailing-empty key", raw: "https://jira.example.com/rest/api/3/issue//comment/1"},
		{name: "garbage", raw: "://jira.example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, issue, comment, ok := parseCommentSelfURL(tt.raw)
			if ok != tt.wantOK {
				t.Fatalf("ok=%v want %v", ok, tt.wantOK)
			}
			if !ok {
				return
			}
			if host != tt.wantHost {
				t.Fatalf("host=%q want %q", host, tt.wantHost)
			}
			if issue != tt.wantIssue {
				t.Fatalf("issue=%q want %q", issue, tt.wantIssue)
			}
			if comment != tt.wantComment {
				t.Fatalf("comment=%q want %q", comment, tt.wantComment)
			}
		})
	}
}

// commentEnrichable is the input filter for read_comment_properties: it must
// admit only comment revisions whose Self URL points at this exact wi.
func TestCommentEnrichable(t *testing.T) {
	wi := &WorkItem{
		Key:  "DEMO-335",
		ID:   "12345",
		Self: "https://jira.example.com/rest/api/3/issue/12345",
	}

	make := func(element, itemHint string) *messaging.Revision {
		opts := []messaging.Option{
			messaging.SetHeader(messaging.HeaderElement, element),
		}
		if itemHint != "" {
			opts = append(opts, messaging.SetHeader(MetadataKeyItemHint, itemHint))
		}
		return messaging.NewRevision(opts...)
	}

	tests := []struct {
		name string
		rev  *messaging.Revision
		want string
	}{
		{
			name: "match by issue id",
			rev:  make(messaging.ElementComment, "https://jira.example.com/rest/api/3/issue/12345/comment/678"),
			want: "678",
		},
		{
			name: "match by issue key",
			rev:  make(messaging.ElementComment, "https://jira.example.com/rest/api/2/issue/DEMO-335/comment/9001"),
			want: "9001",
		},
		{
			name: "host mismatch -> not enrichable",
			rev:  make(messaging.ElementComment, "https://other.example.net/rest/api/3/issue/12345/comment/678"),
			want: "",
		},
		{
			name: "issue mismatch -> not enrichable",
			rev:  make(messaging.ElementComment, "https://jira.example.com/rest/api/3/issue/99999/comment/678"),
			want: "",
		},
		{
			name: "field rev passes through",
			rev:  make(messaging.ElementField, "https://jira.example.com/rest/api/3/issue/12345/comment/678"),
			want: "",
		},
		{
			name: "comment without item_hint passes through",
			rev:  make(messaging.ElementComment, ""),
			want: "",
		},
		{
			name: "non-canonical url passes through",
			rev:  make(messaging.ElementComment, "https://jira.example.com/browse/DEMO-335"),
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := wi.commentEnrichable(tt.rev); got != tt.want {
				t.Fatalf("commentEnrichable=%q, want %q", got, tt.want)
			}
		})
	}
}

// TestAppendJSDPublicHeader pins the contract that the jira.jsd_public header
// is set only when the source comment carried an explicit jsdPublic claim.
// On non-JSM Jira the field is absent in the response (jsdPublic is nil), and
// a synthetic false would slip through the write-side filter at
// workitem.write.go and silently drop on-prem comments during sync.
func TestAppendJSDPublicHeader(t *testing.T) {
	tr := true
	fa := false
	tests := []struct {
		name      string
		jsdPublic *bool
		wantOK    bool
		wantValue bool
	}{
		{name: "absent claim does not emit header", jsdPublic: nil, wantOK: false},
		{name: "explicit true emits header=true", jsdPublic: &tr, wantOK: true, wantValue: true},
		{name: "explicit false emits header=false", jsdPublic: &fa, wantOK: true, wantValue: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := appendJSDPublicHeader(nil, tt.jsdPublic)
			rev := messaging.Comment(opts...)
			var got bool
			ok := rev.Header(MetadataKeyJSDPublic, &got)
			if ok != tt.wantOK {
				t.Fatalf("Header present=%v, want %v", ok, tt.wantOK)
			}
			if ok && got != tt.wantValue {
				t.Fatalf("Header value=%v, want %v", got, tt.wantValue)
			}
		})
	}
}

// New fields on WorkItem pay JSON cost on every batch result in Temporal
// history. This test exists to make that cost visible at review time.
func TestWorkItemJSONRoundTrip(t *testing.T) {
	src := &WorkItem{
		ConnectionName: "example",
		Key:            "DEMO-335",
		ID:             "12345",
		Self:           "https://jira.example.com/rest/api/3/issue/12345",
		ProjectTypeKey: "service_desk",
		PublicRoles:    []string{"role-a", "role-b"},
	}

	data, err := json.Marshal(src)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var asMap map[string]any
	if err := json.Unmarshal(data, &asMap); err != nil {
		t.Fatalf("unmarshal-to-map: %v", err)
	}
	allowed := map[string]bool{
		"connection_name":  true,
		"key":              true,
		"id":               true,
		"self":             true,
		"project_type_key": true,
		"public_roles":     true,
	}
	for k := range asMap {
		if !allowed[k] {
			t.Errorf("unexpected wi field in marshaled JSON: %q (allowed set is %v)", k, keys(allowed))
		}
	}

	var dst WorkItem
	if err := json.Unmarshal(data, &dst); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if dst.ConnectionName != src.ConnectionName ||
		dst.Key != src.Key ||
		dst.ID != src.ID ||
		dst.Self != src.Self ||
		dst.ProjectTypeKey != src.ProjectTypeKey {
		t.Errorf("roundtrip lost a scalar field: got %+v want %+v", dst, src)
	}
	if len(dst.PublicRoles) != 2 || dst.PublicRoles[0] != "role-a" || dst.PublicRoles[1] != "role-b" {
		t.Errorf("roundtrip lost PublicRoles: got %v want %v", dst.PublicRoles, src.PublicRoles)
	}
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestReadReturnsNamedFieldsOffTheEditScreen(t *testing.T) {
	hostname := &models.IssueFieldSchemaScheme{Type: "string", Custom: "textfield"}
	onScreen := &atlassian.WorkItemEditMeta{Fields: map[string]*atlassian.WorkItemFieldMetadata{
		"summary": {Name: "Summary", Key: "summary", Schema: &models.IssueFieldSchemaScheme{Type: "string", System: "summary"}},
	}}
	tests := []struct {
		name     string
		fields   []string
		editMeta *atlassian.WorkItemEditMeta
		assignee any
		want     map[string]any
	}{
		{name: "by name", fields: []string{"hostname"}, editMeta: onScreen, want: map[string]any{"Hostname": "node-1"}},
		{name: "by ID", fields: []string{"customfield_1"}, editMeta: onScreen, want: map[string]any{"Hostname": "node-1"}},
		{name: "excluded", fields: []string{"Hostname", "-Hostname"}, editMeta: onScreen, want: map[string]any{}},
		{name: "unassigned", fields: []string{"assignee"}, editMeta: onScreen, want: map[string]any{"assignee": ""}},
		{
			name: "assignee error", fields: []string{"assignee"}, editMeta: onScreen,
			assignee: map[string]any{"errorMessage": "No permission", "i18nErrorMessage": map[string]any{"i18nKey": "no.permission"}},
			want:     map[string]any{},
		},
		// A copy would carry the source's project and reporter along.
		{name: "all fields", fields: []string{"*all", "-comment"}, editMeta: onScreen, want: map[string]any{"summary": "Broken node"}},
		{name: "nothing is editable", editMeta: &atlassian.WorkItemEditMeta{Fields: map[string]*atlassian.WorkItemFieldMetadata{}}, want: map[string]any{"summary": "Broken node"}},
		{name: "no edit metadata", fields: []string{"Hostname"}, want: map[string]any{"Hostname": "node-1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(func(context.Context, workItemGetArgs) (*workItemGetResult, error) {
				return &workItemGetResult{FieldMap: &atlassian.WorkItemScheme{
					Key:      "DEMO-1",
					EditMeta: test.editMeta,
					Names: map[string]string{
						"assignee": "Assignee", "customfield_1": "Hostname", "project": "Project", "status": "Status", "summary": "Summary",
					},
					Schema: map[string]*models.IssueFieldSchemaScheme{
						"assignee":      {Type: "user", System: "assignee"},
						"customfield_1": hostname,
						"project":       {Type: "project", System: "project"},
						"status":        {Type: "status", System: "status"},
						"summary":       {Type: "string", System: "summary"},
					},
					Fields: map[string]any{
						"assignee":      test.assignee,
						"created":       "2026-06-29T12:00:00.000+0000",
						"updated":       "2026-06-29T12:00:00.000+0000",
						"customfield_1": "node-1",
						"project":       map[string]any{"key": "DEMO"},
						"status":        map[string]any{"id": "1", "name": "Closed"},
						"summary":       "Broken node",
					},
				}}, nil
			}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemFieldMap})
			env.RegisterActivityWithOptions(func(context.Context, workItemChangeLogArgs) (*workItemChangeLogResult, error) {
				return &workItemChangeLogResult{}, nil
			}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemChangeLog})
			env.RegisterActivityWithOptions(func(context.Context, serverInfoArgs) (*serverInfoResult, error) {
				return &serverInfoResult{Info: &models.ServerInformationScheme{BaseURL: "https://jira.example.com"}}, nil
			}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityServerInfo})
			env.RegisterActivityWithOptions(func(context.Context, workItemPropertiesArgs) (*workItemPropertiesResult, error) {
				return &workItemPropertiesResult{}, nil
			}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemProperties})

			got := map[string]any{}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				revs, err := (&WorkItem{ConnectionName: "test", Key: "DEMO-1"}).Read(ctx, WithFieldParticipation(test.fields))
				for _, rev := range revs {
					if rev.Element() == messaging.ElementStatus {
						continue // never on the edit screen, always readable
					}
					name := fieldIDForRevision(rev)
					got[name] = FieldValue(revs, name, messaging.FormatText)
				}
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("Read failed: %v", err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("fields = %v, want %v", got, test.want)
			}
		})
	}
}
