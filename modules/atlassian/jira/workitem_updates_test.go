// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func init() {
	scriptrt.RegisterDurableValueType[any]()
}

func loadTestData(t *testing.T, filename string, out any) error {
	t.Helper()
	// Load a file from testdata
	data, err := os.ReadFile(filepath.Join("testdata", filename))
	if err != nil {
		t.Fatalf("failed to read test data: %v", err)
	}
	return json.Unmarshal(data, out)
}

func TestAddRevision(t *testing.T) {
	type args struct {
		Meta         *atlassian.WorkItemFieldMetadata
		CanMerge     bool
		CurrentValue any
		Rev          *messaging.Revision
	}

	var allArgs []args
	if err := loadTestData(t, "addrevision_have.json", &allArgs); err != nil {
		t.Fatal(err)
	}
	updates := new(workItemUpdates)
	for _, a := range allArgs {
		updates.AddRevision(a.Meta, a.CanMerge, a.CurrentValue, a.Rev)
	}
	var want map[string]any
	if err := loadTestData(t, "addrevision_want.json", &want); err != nil {
		t.Fatal(err)
	}
	got, err := atlassian.CoerceViaJSONTo[map[string]any](updates)
	if err != nil {
		t.Fatal(err)
	}

	var mapeq func(a, b map[string]any) bool
	mapeq = func(a, b map[string]any) bool {
		if len(a) != len(b) {
			return false
		}
		for k, v := range a {
			vb, ok := b[k]
			if !ok {
				return false
			}
			switch vt := v.(type) {
			case map[string]any:
				return mapeq(vt, vb.(map[string]any))
			case string, int, bool, float64:
				return v == vb
			}
		}
		return true
	}
	if !mapeq(got, want) {
		t.Errorf("got: %#v !=\nwant %#v", got, want)
	}
}

func TestAddRevisionRemoteLinkUsesRemoteLinkCollection(t *testing.T) {
	updates := new(workItemUpdates)
	meta := &atlassian.WorkItemFieldMetadata{
		Name: "RemoteWorkItemLink",
		Key:  "RemoteWorkItemLink",
		Schema: &models.IssueFieldSchemaScheme{
			Type:   "*RemoteWorkItemLink",
			System: "RemoteWorkItemLink",
		},
		Operations: []string{"add", "remove", "set"},
	}

	err := updates.AddRevision(meta, true, nil, RemoteLink(
		"https://jira.example.com/browse/DEMO-123",
		"DEMO-123",
		"ticket_sync:SRC-1:DEMO-123",
		"",
		"",
		nil,
	))
	if err != nil {
		t.Fatalf("AddRevision returned error: %v", err)
	}

	if len(updates.RemoteLinks) != 1 {
		t.Fatalf("remote links = %d, want 1", len(updates.RemoteLinks))
	}
	if updates.RemoteLinks[0].GlobalID != "ticket_sync:SRC-1:DEMO-123" {
		t.Errorf("globalID = %q, want ticket_sync:SRC-1:DEMO-123", updates.RemoteLinks[0].GlobalID)
	}
	if updates.RemoteLinks[0].Object == nil {
		t.Fatalf("remote link object = nil")
	}
	if updates.RemoteLinks[0].Object.URL != "https://jira.example.com/browse/DEMO-123" {
		t.Errorf("url = %q", updates.RemoteLinks[0].Object.URL)
	}
	if updates.Fields != nil || len(updates.Operations) != 0 {
		t.Fatalf("remote link was routed through issue edit payload: fields=%#v operations=%#v", updates.Fields, updates.Operations)
	}
}

func TestAddRevisionCommentVisibility(t *testing.T) {
	meta := &atlassian.WorkItemFieldMetadata{
		Key:        "comment",
		Operations: []string{"add"},
		Schema: &models.IssueFieldSchemaScheme{
			Type:   "comments-page",
			System: "comment",
		},
	}
	headers, err := NewCommentVisibility("group", "dcops")
	if err != nil {
		t.Fatal(err)
	}

	updates := new(workItemUpdates)
	err = updates.AddRevision(meta, true, nil, messaging.Comment(
		messaging.SetContent(messaging.FormatText, "provider-visible"),
		messaging.SetHeader(MetadataKeyCommentVisibility, headers),
	))
	if err != nil {
		t.Fatal(err)
	}

	ops := updates.Operations["comment"]
	if len(ops) != 1 {
		t.Fatalf("expected one comment operation, got %d", len(ops))
	}
	comment, ok := ops[0]["add"].(*models.IssueCommentScheme)
	if !ok {
		t.Fatalf("expected IssueCommentScheme, got %T", ops[0]["add"])
	}
	if comment.Visibility == nil {
		t.Fatal("expected comment visibility")
	}
	if comment.Visibility.Type != "group" || comment.Visibility.Value != "dcops" {
		t.Fatalf("unexpected visibility: %#v", comment.Visibility)
	}
}

func TestAddRevisionCommentVisibilityOverridesNativeComment(t *testing.T) {
	meta := &atlassian.WorkItemFieldMetadata{
		Key:        "comment",
		Operations: []string{"add"},
		Schema: &models.IssueFieldSchemaScheme{
			Type:   "comments-page",
			System: "comment",
		},
	}
	headers, err := NewCommentVisibility("role", "Developers")
	if err != nil {
		t.Fatal(err)
	}

	updates := new(workItemUpdates)
	err = updates.AddRevision(meta, true, nil, messaging.Comment(
		messaging.SetContent(FormatComment, &models.IssueCommentScheme{
			Body: &models.CommentNodeScheme{
				Type:    "doc",
				Version: 1,
				Content: []*models.CommentNodeScheme{{
					Type: "paragraph",
					Content: []*models.CommentNodeScheme{{
						Type: "text",
						Text: "native comment",
					}},
				}},
			},
			Visibility: &models.CommentVisibilityScheme{
				Type:  "group",
				Value: "old-group",
			},
		}),
		messaging.SetHeader(MetadataKeyCommentVisibility, headers),
	))
	if err != nil {
		t.Fatal(err)
	}

	ops := updates.Operations["comment"]
	if len(ops) != 1 {
		t.Fatalf("expected one comment operation, got %d", len(ops))
	}
	comment, ok := ops[0]["add"].(*models.IssueCommentScheme)
	if !ok {
		t.Fatalf("expected IssueCommentScheme, got %T", ops[0]["add"])
	}
	if comment.Visibility == nil {
		t.Fatal("expected comment visibility")
	}
	if comment.Visibility.Type != "role" || comment.Visibility.Value != "Developers" {
		t.Fatalf("unexpected visibility: %#v", comment.Visibility)
	}
}

// TestAddRevisionCommentVisibilityClear pins that jira.comment_visibility(None)
// produces a write payload that emits "visibility": null. The upstream
// IssueCommentScheme.Visibility field carries json:",omitempty" which would
// drop a typed-nil pointer; the writeCommentSchemeWithClear wrapper bypasses
// that so Jira sees an explicit null and clears the existing restriction on
// edit.
func TestAddRevisionCommentVisibilityClear(t *testing.T) {
	meta := &atlassian.WorkItemFieldMetadata{
		Key:        "comment",
		Operations: []string{"add"},
		Schema: &models.IssueFieldSchemaScheme{
			Type:   "comments-page",
			System: "comment",
		},
	}

	updates := new(workItemUpdates)
	err := updates.AddRevision(meta, true, nil, messaging.Comment(
		messaging.SetContent(messaging.FormatText, "clear-vis comment"),
		messaging.SetHeader(MetadataKeyCommentVisibility, (*CommentVisibility)(nil)),
	))
	if err != nil {
		t.Fatal(err)
	}

	ops := updates.Operations["comment"]
	if len(ops) != 1 {
		t.Fatalf("expected one comment operation, got %d", len(ops))
	}
	wrapper, ok := ops[0]["add"].(*writeCommentSchemeWithClear)
	if !ok {
		t.Fatalf("expected *writeCommentSchemeWithClear for clear-visibility intent, got %T", ops[0]["add"])
	}
	out, err := json.Marshal(wrapper)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(out, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	v, present := decoded["visibility"]
	if !present {
		t.Fatalf("expected visibility key present, got %s", out)
	}
	if v != nil {
		t.Fatalf("expected visibility null, got %v (%s)", v, out)
	}
}

// TestAddRevisionCommentVisibilityAbsent pins that an unset visibility header
// emits no visibility key at all so an edit leaves the existing restriction
// untouched.
func TestAddRevisionCommentVisibilityAbsent(t *testing.T) {
	meta := &atlassian.WorkItemFieldMetadata{
		Key:        "comment",
		Operations: []string{"add"},
		Schema: &models.IssueFieldSchemaScheme{
			Type:   "comments-page",
			System: "comment",
		},
	}

	updates := new(workItemUpdates)
	err := updates.AddRevision(meta, true, nil, messaging.Comment(
		messaging.SetContent(messaging.FormatText, "no-vis-claim comment"),
	))
	if err != nil {
		t.Fatal(err)
	}

	ops := updates.Operations["comment"]
	if len(ops) != 1 {
		t.Fatalf("expected one comment operation, got %d", len(ops))
	}
	comment, ok := ops[0]["add"].(*models.IssueCommentScheme)
	if !ok {
		t.Fatalf("expected *IssueCommentScheme for no-claim path, got %T", ops[0]["add"])
	}
	out, err := json.Marshal(comment)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(out, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, present := decoded["visibility"]; present {
		t.Fatalf("expected visibility key absent, got %s", out)
	}
}

// TestAddRevisionCommentProperties pins that a jira.comment_properties
// header on the revision flows through to the outbound IssueCommentScheme.
// The patched upstream type already has Properties, so the property array
// goes directly on the comment without any wrapper.
func TestAddRevisionCommentProperties(t *testing.T) {
	meta := &atlassian.WorkItemFieldMetadata{
		Key:        "comment",
		Operations: []string{"add"},
		Schema: &models.IssueFieldSchemaScheme{
			Type:   "comments-page",
			System: "comment",
		},
	}

	updates := new(workItemUpdates)
	err := updates.AddRevision(meta, true, nil, messaging.Comment(
		messaging.SetContent(messaging.FormatText, "tagged comment"),
		messaging.SetHeader(MetadataKeyCommentProperties, map[string]any{
			"maestro.sync.source": map[string]any{"url": "https://jira.example.com/comment/9"},
		}),
	))
	if err != nil {
		t.Fatal(err)
	}

	ops := updates.Operations["comment"]
	if len(ops) != 1 {
		t.Fatalf("expected one comment operation, got %d", len(ops))
	}
	comment, ok := commentSchemeFromOp(ops[0]["add"])
	if !ok {
		t.Fatalf("expected commentSchemeFromOp to unwrap, got %T", ops[0]["add"])
	}
	if len(comment.Properties) != 1 {
		t.Fatalf("expected one property, got %d", len(comment.Properties))
	}
	if comment.Properties[0].Key != "maestro.sync.source" {
		t.Fatalf("property key = %q, want maestro.sync.source", comment.Properties[0].Key)
	}
}

func TestNewCommentVisibility(t *testing.T) {
	tests := []struct {
		name    string
		type_   string
		value   string
		wantErr bool
	}{
		{name: "role ok", type_: "role", value: "Developers"},
		{name: "group ok", type_: "group", value: "dcops"},
		{name: "empty type", type_: "", value: "Developers", wantErr: true},
		{name: "unknown type", type_: "anonymous", value: "Developers", wantErr: true},
		{name: "empty value", type_: "role", value: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := NewCommentVisibility(tt.type_, tt.value)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for type=%q value=%q", tt.type_, tt.value)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if v.Type != tt.type_ || v.Value != tt.value {
				t.Fatalf("got %#v, want type=%q value=%q", v, tt.type_, tt.value)
			}
		})
	}
}

// TestCommentVisibilityNilReceiverAttrs pins that Attrs on a typed-nil
// receiver returns an empty StarDict instead of panicking. The repro is
// a Starlark caller invoking jira.comment_visibility(None) — the runtime
// exposes the typed-nil via toStarValue, which calls Attrs to build the
// Starlark struct.
func TestCommentVisibilityNilReceiverAttrs(t *testing.T) {
	var v *CommentVisibility
	dict := v.Attrs()
	if dict == nil {
		t.Fatalf("Attrs returned nil dict")
	}
	if _, ok := dict["type"]; !ok {
		t.Fatalf("Attrs missing type key on nil receiver: %v", dict)
	}
	if _, ok := dict["value"]; !ok {
		t.Fatalf("Attrs missing value key on nil receiver: %v", dict)
	}
}

func assertWorkItemUpdatePayload(t *testing.T, got, want workItemUpdates) {
	t.Helper()
	gotJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	wantJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("update payload = %s, want %s", gotJSON, wantJSON)
	}
	if got.IsEmpty() != want.IsEmpty() || got.IsSparse() != want.IsSparse() {
		t.Error("update would select a different write path")
	}
	if len(got.Attachments) != 0 || len(got.AttachmentMediaIDs) != 0 || len(got.RemoteLinks) != 0 {
		t.Error("update unexpectedly queued attachments or remote links")
	}
}

func TestAddRevisionOperationSelection(t *testing.T) {
	values := []any{"alpha", "beta"}
	tests := []struct {
		name       string
		operations []string
		itemHint   string
		want       workItemUpdates
	}{
		{
			name: "edit takes precedence with an item hint", operations: []string{"set", "add", "edit"}, itemHint: "existing",
			want: workItemUpdates{Operations: map[string][]map[string]any{"customfield_1": {{"edit": "alpha"}, {"edit": "beta"}}}},
		},
		{
			name: "edit without a hint adds", operations: []string{"edit", "set"},
			want: workItemUpdates{Operations: map[string][]map[string]any{"customfield_1": {{"add": "alpha"}, {"add": "beta"}}}},
		},
		{
			name: "add takes precedence over set", operations: []string{"set", "add"},
			want: workItemUpdates{Operations: map[string][]map[string]any{"customfield_1": {{"add": "alpha"}, {"add": "beta"}}}},
		},
		{
			name: "set uses fields", operations: []string{"set"},
			want: workItemUpdates{Fields: map[string]any{"customfield_1": values}},
		},
		{name: "unsupported operations produce no update", operations: []string{"remove"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := &atlassian.WorkItemFieldMetadata{
				Key: "customfield_1", Operations: tt.operations,
				Schema: &models.IssueFieldSchemaScheme{Type: "array", Items: "option"},
			}
			var got workItemUpdates
			err := got.AddRevision(meta, true, nil, messaging.Field("customfield_1",
				messaging.SetContent(messaging.FormatText, values),
				messaging.SetHeader(MetadataKeyItemHint, tt.itemHint),
			))
			if err != nil {
				t.Fatal(err)
			}
			assertWorkItemUpdatePayload(t, got, tt.want)
		})
	}
}

func TestAddRevisionAllowedValues(t *testing.T) {
	allowed := map[string]any{"id": "100", "name": "Alpha"}
	tests := []struct {
		name    string
		value   any
		remove  bool
		hint    string
		want    workItemUpdates
		wantErr bool
	}{
		{
			name: "filter invalid array elements", value: []string{"unknown", "ALPHA"},
			want: workItemUpdates{Fields: map[string]any{"customfield_1": []any{allowed}}},
		},
		{
			name: "wrap an allowed scalar for an array field", value: "100",
			want: workItemUpdates{Fields: map[string]any{"customfield_1": []any{allowed}}},
		},
		{name: "reject an unmatched scalar", value: "unknown", wantErr: true},
		{
			name: "remove an allowed value by hint", remove: true, hint: "alpha",
			want: workItemUpdates{Operations: map[string][]map[string]any{"customfield_1": {{"remove": allowed}}}},
		},
		{name: "ignore removal of an unknown value", remove: true, hint: "unknown"},
		{name: "ignore removal without a target", remove: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := &atlassian.WorkItemFieldMetadata{
				Key: "customfield_1", Operations: []string{"set", "remove"},
				Schema: &models.IssueFieldSchemaScheme{Type: "array", Items: "option"}, AllowedValues: []any{allowed},
			}
			opts := []messaging.Option{messaging.SetHeader(MetadataKeyItemHint, tt.hint)}
			if tt.remove {
				opts = append(opts, messaging.Remove())
			} else {
				opts = append(opts, messaging.SetContent(messaging.FormatText, tt.value))
			}
			var got workItemUpdates
			err := got.AddRevision(meta, true, nil, messaging.Field(meta.Key, opts...))
			if (err != nil) != tt.wantErr {
				t.Fatalf("AddRevision error = %v, want error = %v", err, tt.wantErr)
			}
			assertWorkItemUpdatePayload(t, got, tt.want)
		})
	}
}

func TestAddRevisionMatchesOptionByPresentIDs(t *testing.T) {
	memory := map[string]any{"id": "1", "value": "Memory"}
	disk := map[string]any{"id": "2", "value": "Disk"}
	tests := []struct {
		name    string
		value   any
		legacy  bool
		want    any
		wantErr bool
	}{
		{name: "dict with a value", value: map[string]any{"value": "disk"}, want: disk},
		{name: "dict with an id", value: map[string]any{"id": "2"}, want: disk},
		{name: "string", value: "Disk", want: disk},
		{name: "unknown dict", value: map[string]any{"value": "Network"}, wantErr: true},
		{name: "empty string", value: "", wantErr: true},
		{name: "recorded histories keep the first option", value: map[string]any{"value": "disk"}, legacy: true, want: memory},
		{name: "list with one known option", value: []any{"Network", "Disk"}, want: []any{disk}},
		{name: "list with no known option", value: []any{map[string]any{"value": "Network"}}, wantErr: true},
		{name: "empty list clears the field", value: []any{}, want: []any(nil)},
		{name: "recorded histories clear the field", value: []any{"Network"}, legacy: true, want: []any(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schemaType := "option"
			if reflect.TypeOf(tt.value).Kind() == reflect.Slice {
				schemaType = "array"
			}
			meta := &atlassian.WorkItemFieldMetadata{
				Key: "customfield_1", Operations: []string{"set"},
				Schema: &models.IssueFieldSchemaScheme{Type: schemaType}, AllowedValues: []any{memory, disk},
			}
			got := workItemUpdates{matchEmptyIDs: tt.legacy}
			err := got.AddRevision(meta, true, nil, messaging.Field(meta.Key, messaging.SetContent(messaging.FormatText, tt.value)))
			if (err != nil) != tt.wantErr {
				t.Fatalf("AddRevision error = %v, want error = %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(got.Fields["customfield_1"], tt.want) {
				t.Fatalf("customfield_1 = %v, want %v", got.Fields["customfield_1"], tt.want)
			}
		})
	}
}

func TestAddRevisionMissingCommentTargets(t *testing.T) {
	const self = "https://jira.example.com/rest/api/3/issue/1/comment/42"
	page := &models.IssueCommentPageScheme{Comments: []*models.IssueCommentScheme{{ID: "42", Self: self}}}
	tests := []struct {
		name    string
		current any
		hint    string
		remove  bool
		wantOp  string
		wantID  string
	}{
		{name: "missing edit target adds a comment", current: page, hint: self + "0", wantOp: "add"},
		{name: "malformed comment page adds a comment", current: "invalid", hint: self, wantOp: "add"},
		{name: "remove an existing comment", current: page, hint: self, remove: true, wantOp: "remove", wantID: "42"},
		{name: "missing removal target is ignored", current: page, hint: self + "0", remove: true},
		{name: "removal without a hint is ignored", current: page, remove: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := &atlassian.WorkItemFieldMetadata{
				Key: "comment", Operations: []string{"add", "edit", "remove"},
				Schema: &models.IssueFieldSchemaScheme{Type: "comments-page", System: "comment"},
			}
			opts := []messaging.Option{
				messaging.SetContent(messaging.FormatText, "updated"),
				messaging.SetHeader(MetadataKeyItemHint, tt.hint),
			}
			if tt.remove {
				opts = append(opts, messaging.Remove())
			}
			var got, want workItemUpdates
			if err := got.AddRevision(meta, true, tt.current, messaging.Comment(opts...)); err != nil {
				t.Fatal(err)
			}
			if tt.wantOp != "" {
				comment := &models.IssueCommentScheme{ID: tt.wantID}
				if tt.wantOp == "add" {
					comment.Body = &models.CommentNodeScheme{Type: "doc", Version: 1, Content: []*models.CommentNodeScheme{
						{Type: "paragraph", Content: []*models.CommentNodeScheme{{Type: "text", Text: "updated"}}},
					}}
				}
				want.Operations = map[string][]map[string]any{"comment": {{tt.wantOp: comment}}}
			}
			assertWorkItemUpdatePayload(t, got, want)
		})
	}
}

func TestAddRevisionTransitions(t *testing.T) {
	transition := &models.IssueTransitionScheme{
		ID: "31", Name: "Resolve", To: &models.StatusScheme{ID: "3", Name: "Done", Description: "Work completed"},
	}
	meta := &atlassian.WorkItemFieldMetadata{
		Key: "status", Schema: &models.IssueFieldSchemaScheme{Type: "status", System: "status"}, AllowedValues: []any{transition},
	}
	current := &models.StatusScheme{ID: "1", Name: "Open", Description: "Work pending"}
	for _, target := range []string{"resolve", "31", "DONE", "3", "work completed", "open", "unknown"} {
		t.Run(target, func(t *testing.T) {
			var got, want workItemUpdates
			err := got.AddRevision(meta, true, current, Transition(target))
			if target == "unknown" {
				if !errors.Is(err, ErrTransitionNotFound) || !strings.Contains(err.Error(), "Resolve") {
					t.Fatalf("AddRevision error = %v, want missing transition with available transition name", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if target != "open" {
					want.Transition = transition
				}
			}
			assertWorkItemUpdatePayload(t, got, want)
		})
	}
}

func TestAddRevisionNativeUserAccountID(t *testing.T) {
	for _, field := range []string{"assignee", "reporter"} {
		t.Run(field, func(t *testing.T) {
			meta := &atlassian.WorkItemFieldMetadata{
				Key: field, Operations: []string{"set"},
				Schema: &models.IssueFieldSchemaScheme{Type: "user", System: field},
			}
			var updates workItemUpdates
			err := updates.AddRevision(meta, true, nil, messaging.Field(field,
				messaging.SetContent(fieldSchemaFormat(meta.Schema), map[string]any{"accountId": "account-123"}),
			))
			if err != nil {
				t.Fatal(err)
			}
			assertWorkItemUpdatePayload(t, updates, workItemUpdates{Fields: map[string]any{
				field: &models.UserDetailScheme{AccountID: "account-123"},
			}})
		})
	}
}

func TestAddRevisionUserConversionErrors(t *testing.T) {
	for _, operation := range []string{"set", "add", "edit"} {
		for _, payload := range []struct {
			name  string
			value any
		}{
			{name: "malformed account ID", value: map[string]any{"accountId": 123}},
			{name: "unsupported content", value: true},
		} {
			t.Run(operation+"/"+payload.name, func(t *testing.T) {
				meta := &atlassian.WorkItemFieldMetadata{
					Key: "assignee", Operations: []string{operation},
					Schema: &models.IssueFieldSchemaScheme{Type: "user", System: "assignee"},
				}
				var updates workItemUpdates
				err := updates.AddRevision(meta, true, nil, messaging.Assignment(
					messaging.SetContent(fieldSchemaFormat(meta.Schema), payload.value),
					messaging.SetHeader(MetadataKeyItemHint, "previous-account"),
				))
				if err == nil {
					t.Fatal("expected a user conversion error")
				}
				if !updates.IsEmpty() {
					t.Fatalf("invalid user produced an update: %#v", updates)
				}
			})
		}
	}
}
