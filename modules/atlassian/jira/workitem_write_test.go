// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestCommentSyncRendersServerImagesInline(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(context.Context, mediaIDArgs) (*mediaIDResult, error) {
		return nil, nil // Jira Server has no media UUIDs.
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityMediaID})
	env.RegisterActivityWithOptions(func(context.Context, workItemAttachArgs) (*workItemAttachResult, error) {
		return &workItemAttachResult{Content: "https://jira.example.com/attachment/123", MimeType: "image/png"}, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemAttach})
	var rendered []string
	env.RegisterActivityWithOptions(func(_ context.Context, args workItemCommentAddArgs) (*workItemCommentAddResult, error) {
		comment, err := atlassian.CoerceViaJSONTo[*models.IssueCommentScheme](args.Comment)
		if err != nil {
			return nil, err
		}
		body, err := atlassian.CoerceViaJSONTo[map[string]any](comment.Body)
		if err != nil {
			return nil, err
		}
		wiki, err := atlassian.ADFToWikiMarkup(body)
		if err != nil {
			return nil, err
		}
		rendered = append(rendered, wiki)
		return &workItemCommentAddResult{}, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemCommentAdd})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		cfg := &config{
			WorkItem: &WorkItem{Key: "DST-1", ID: "1", ConnectionName: "destination"},
			FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{
				"comment": {
					Key: "comment", Name: "Comment",
					Schema:     &models.IssueFieldSchemaScheme{System: "comment", Type: "comments-page"},
					Operations: []string{"add"},
				},
			},
			FieldValues: map[string]any{"comment": &atlassian.WorkItemCommentPageScheme{}},
		}
		var revisions []*messaging.Revision
		// Repeated references must retain the image hint when the media lookup is cached.
		for range 2 {
			revisions = append(revisions, messaging.Comment(
				messaging.SetContent(FormatADF, &models.CommentNodeScheme{Type: "doc", Version: 1, Content: []*models.CommentNodeScheme{
					{Type: "mediaSingle", Content: []*models.CommentNodeScheme{
						{Type: "media", Attrs: map[string]any{"type": "file", "id": "source-media", "collection": ""}},
					}},
				}}),
				messaging.SetHeader(MetadataKeyMediaIDMapping, map[string]*scriptrt.File{
					"source-media": {Name: "image.png", FileSource: "jira:source", FileSourceInternalID: "123"},
				}),
			))
		}
		_, err := processRevisions(ctx, cfg, revisions)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(rendered) != 2 {
		t.Fatalf("rendered %d comments, want 2", len(rendered))
	}
	for _, wiki := range rendered {
		if want := "!https://jira.example.com/attachment/123!"; wiki != want {
			t.Errorf("rendered comment = %q, want %q", wiki, want)
		}
	}
}

func TestWriteCopiesLabels(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	registerLabelsRead(env, []string{"gpu", "urgent"}, nil)
	var got map[string][]map[string]any
	env.RegisterActivityWithOptions(func(_ context.Context, args workItemEditArgs) (*workItemEditResult, error) {
		got = args.Update.Operations
		return &workItemEditResult{WorkItem: args.WorkItem}, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemUpdate})

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		revs, err := (&WorkItem{ConnectionName: "test", Key: "SRC-1"}).Read(ctx, WithFieldParticipation([]string{"labels"}))
		if err != nil {
			return err
		}
		return (&WorkItem{ConnectionName: "test", Key: "DST-1"}).Write(ctx, revs)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	want := map[string][]map[string]any{"labels": {{"add": "gpu"}, {"add": "urgent"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("operations = %v, want %v", got, want)
	}
}

func TestProcessRevisionsRejectsBeforeWriting(t *testing.T) {
	for _, failFast := range []bool{false, true} {
		name := "accumulate errors"
		if failFast {
			name = "fail fast"
		}
		t.Run(name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			wi := &WorkItem{Key: "DEMO-1", ID: "1", ConnectionName: "example"}
			writes := 0
			env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				switch info.ActivityType.Name {
				case ModuleName + "/" + ActivityWorkItemUpdate,
					ModuleName + "/" + ActivityWorkItemAttach,
					ModuleName + "/" + ActivityWorkItemCommentAdd,
					ModuleName + "/" + ActivityWorkItemRemoteLinkUpdate,
					ModuleName + "/" + ActivityWorkItemTransition:
					writes++
				}
			})
			for _, a := range []struct {
				name string
				fn   any
			}{
				{ActivityWorkItemUpdate, func(context.Context, workItemEditArgs) (*workItemEditResult, error) {
					return &workItemEditResult{WorkItem: wi}, nil
				}},
				{ActivityWorkItemAttach, func(context.Context, workItemAttachArgs) (*workItemAttachResult, error) {
					return &workItemAttachResult{}, nil
				}},
				{ActivityWorkItemCommentAdd, func(context.Context, workItemCommentAddArgs) (*workItemCommentAddResult, error) {
					return &workItemCommentAddResult{}, nil
				}},
				{ActivityWorkItemRemoteLinkUpdate, func(context.Context, workItemRemoteLinkUpdateArgs) (*workItemRemoteLinkUpdateResult, error) {
					return &workItemRemoteLinkUpdateResult{}, nil
				}},
				{ActivityWorkItemTransition, func(context.Context, workItemTransitionArgs) (*workItemTransitionResult, error) {
					return &workItemTransitionResult{}, nil
				}},
			} {
				env.RegisterActivityWithOptions(a.fn, activity.RegisterOptions{Name: ModuleName + "/" + a.name})
			}
			var result *WorkItem
			var revisionErr error
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				cfg := &config{
					WorkItem: wi, FailFast: failFast,
					FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{
						"summary":            {Key: "summary", Operations: []string{"set"}, Schema: &models.IssueFieldSchemaScheme{Type: "string", System: "summary"}},
						"comment":            {Key: "comment", Operations: []string{"add"}, Schema: &models.IssueFieldSchemaScheme{Type: "comments-page", System: "comment"}},
						"attachment":         {Key: "attachment", Schema: &models.IssueFieldSchemaScheme{Type: "array", System: "attachment"}},
						"remoteworkitemlink": {Key: "RemoteWorkItemLink", Schema: &models.IssueFieldSchemaScheme{Type: "*RemoteWorkItemLink", System: "RemoteWorkItemLink"}},
						"status":             {Key: "status", Schema: &models.IssueFieldSchemaScheme{Type: "status", System: "status"}},
					},
					FieldValues: map[string]any{
						"comment": &models.IssueCommentPageScheme{},
						"status":  &models.StatusScheme{ID: "1", Name: "Open", Description: "Work pending"},
					},
				}
				result, revisionErr = processRevisions(ctx, cfg, []*messaging.Revision{
					messaging.Message(messaging.SetContent(messaging.FormatText, "New summary")),
					messaging.Attachment(messaging.SetContent(messaging.FormatFile, &scriptrt.File{FileSourceInternalID: "file-1"})),
					messaging.Comment(messaging.SetContent(messaging.FormatText, "New comment")),
					RemoteLink("https://example.com/runbook", "Runbook", "", "", "", nil),
					Transition("unknown"),
					messaging.Link(messaging.SetContent(messaging.FormatText, "unsupported link format")),
				})
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if !errors.Is(revisionErr, ErrTransitionNotFound) {
				t.Fatalf("processRevisions error = %v, want ErrTransitionNotFound", revisionErr)
			}
			if got := strings.Contains(revisionErr.Error(), "no expected content formats"); got == failFast {
				t.Errorf("second revision error present = %v, failFast = %v: %v", got, failFast, revisionErr)
			}
			if result != nil || writes != 0 {
				t.Errorf("processRevisions returned %#v and started %d writes", result, writes)
			}
		})
	}
}

func TestProcessRevisionsCommentFetchFailurePreventsWrites(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	writes := 0
	env.RegisterActivityWithOptions(func(context.Context, workItemCommentPageArgs) (*workItemCommentPageResult, error) {
		return nil, temporal.NewNonRetryableApplicationError("comment fetch failed", "test", nil)
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemCommentPage})
	env.RegisterActivityWithOptions(func(context.Context, workItemEditArgs) (*workItemEditResult, error) {
		writes++
		return nil, nil
	}, activity.RegisterOptions{Name: ModuleName + "/" + ActivityWorkItemUpdate})
	var result *WorkItem
	var revisionErr error
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		cfg := &config{
			WorkItem: &WorkItem{Key: "DEMO-1", ID: "1", ConnectionName: "example"}, narrowFetch: true,
			FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{
				"summary": {Key: "summary", Operations: []string{"set"}, Schema: &models.IssueFieldSchemaScheme{Type: "string", System: "summary"}},
				"comment": {Key: "comment", Operations: []string{"edit"}, Schema: &models.IssueFieldSchemaScheme{Type: "comments-page", System: "comment"}},
			},
			FieldValues: map[string]any{},
		}
		result, revisionErr = processRevisions(ctx, cfg, []*messaging.Revision{
			messaging.Message(messaging.SetContent(messaging.FormatText, "New summary")),
			messaging.Comment(
				messaging.SetContent(messaging.FormatText, "Edited comment"),
				messaging.SetHeader(MetadataKeyItemHint, "https://jira.example.com/rest/api/3/issue/1/comment/42"),
			),
		})
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if revisionErr == nil || !strings.Contains(revisionErr.Error(), "comment fetch failed") {
		t.Fatalf("processRevisions error = %v, want comment fetch failure", revisionErr)
	}
	if result != nil || writes != 0 {
		t.Errorf("processRevisions returned %#v and wrote %d times", result, writes)
	}
}

// TestShouldSkipCommentRevision pins the write-side filter matrix. The two
// claim axes (JSDPublic, Visibility) and the private_comments override are
// the only inputs; failure modes for a stray axis (e.g. on-prem reads
// emitting a synthetic jsd_public=false) silently dropped on-prem comments
// during sync until the read side stopped synthesizing the header.
func TestShouldSkipCommentRevision(t *testing.T) {
	roleVis, err := NewCommentVisibility(CommentVisibilityTypeRole, "Developers")
	if err != nil {
		t.Fatalf("NewCommentVisibility: %v", err)
	}

	tests := []struct {
		name            string
		opts            []messaging.Option
		privateComments bool
		publicRoles     []string
		wantSkip        bool
	}{
		{
			name: "no claim headers, plain comment writes through",
		},
		{
			name: "jsd_public=true writes through",
			opts: []messaging.Option{messaging.SetHeader(MetadataKeyJSDPublic, true)},
		},
		{
			name:     "jsd_public=false skipped without private_comments",
			opts:     []messaging.Option{messaging.SetHeader(MetadataKeyJSDPublic, false)},
			wantSkip: true,
		},
		{
			name:            "jsd_public=false written when private_comments=true",
			opts:            []messaging.Option{messaging.SetHeader(MetadataKeyJSDPublic, false)},
			privateComments: true,
		},
		{
			name:     "role-restricted skipped when role not in public_roles",
			opts:     []messaging.Option{messaging.SetHeader(MetadataKeyCommentVisibility, roleVis)},
			wantSkip: true,
		},
		{
			name:        "role-restricted written when role in public_roles",
			opts:        []messaging.Option{messaging.SetHeader(MetadataKeyCommentVisibility, roleVis)},
			publicRoles: []string{"Developers"},
		},
		{
			name:        "role-restricted skipped when public_roles names a different role",
			opts:        []messaging.Option{messaging.SetHeader(MetadataKeyCommentVisibility, roleVis)},
			publicRoles: []string{"Administrators"},
			wantSkip:    true,
		},
		{
			name:            "role-restricted written when private_comments=true ignores public_roles",
			opts:            []messaging.Option{messaging.SetHeader(MetadataKeyCommentVisibility, roleVis)},
			privateComments: true,
		},
		{
			name: "jsd_public=false plus role-restricted skipped on either axis",
			opts: []messaging.Option{
				messaging.SetHeader(MetadataKeyJSDPublic, false),
				messaging.SetHeader(MetadataKeyCommentVisibility, roleVis),
			},
			publicRoles: []string{"Developers"},
			wantSkip:    true,
		},
		{
			name: "typed-nil visibility passes the filter as a clear-visibility request",
			opts: []messaging.Option{messaging.SetHeader(MetadataKeyCommentVisibility, (*CommentVisibility)(nil))},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rev := messaging.Comment(tt.opts...)
			if got := shouldSkipCommentRevision(rev, tt.privateComments, tt.publicRoles); got != tt.wantSkip {
				t.Fatalf("shouldSkipCommentRevision = %v, want %v", got, tt.wantSkip)
			}
		})
	}
}

func TestProcessRevisionsRejectsInvalidAssignmentBeforeWriting(t *testing.T) {
	for _, failFast := range []bool{false, true} {
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		var result *WorkItem
		var revisionErr error
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			cfg := &config{
				WorkItem: &WorkItem{Key: "TEST-1", ID: "1", ConnectionName: "example"},
				FailFast: failFast,
				FieldsMetadata: map[string]*atlassian.WorkItemFieldMetadata{
					"summary":  {Key: "summary", Operations: []string{"set"}, Schema: &models.IssueFieldSchemaScheme{Type: "string", System: "summary"}},
					"assignee": {Key: "assignee", Operations: []string{"set"}, Schema: &models.IssueFieldSchemaScheme{Type: "user", System: "assignee"}},
				},
			}
			result, revisionErr = processRevisions(ctx, cfg, []*messaging.Revision{
				messaging.Message(messaging.SetContent(messaging.FormatText, "Updated summary")),
				messaging.Assignment(messaging.SetContent("application/vnd.atlassian.jira.assignee+json", map[string]any{"accountId": 123})),
			})
			return nil
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
		if revisionErr == nil || result != nil {
			t.Fatalf("processRevisions returned %#v, %v; want a conversion error", result, revisionErr)
		}
	}
}
