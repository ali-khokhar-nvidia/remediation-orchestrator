// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
)

func fieldSchemaFormat(schema *models.IssueFieldSchemaScheme) string {
	f := schema.Custom
	if f == "" {
		f = schema.System
	}
	return FormatJiraJsonPrefix + "." + f + "+json"
}

func fieldIDForRevision(rev *messaging.Revision) string {
	switch rev.Element() {
	case messaging.ElementAttachment:
		return "attachment"
	case messaging.ElementComment:
		return "comment"
	case messaging.ElementField:
		if k, ok := rev.Key(); ok {
			return k
		}
		return ""
	case messaging.ElementLink:
		return "RemoteWorkItemLink"
	case messaging.ElementAssignment:
		return "assignee"
	case messaging.ElementMessage:
		return "summary"
	case messaging.ElementStatus:
		return "status"
	default:
		return ""
	}
}

type standardIdentifiers struct {
	ID          string `json:"id,omitempty"`
	AccountID   string `json:"accountId,omitempty"`
	Value       string `json:"value,omitempty"`
	Name        string `json:"name,omitempty"`
	DisplayName string `json:"displayName,omitempty"`
	Key         string `json:"key,omitempty"`
}

func (i standardIdentifiers) Empty() bool {
	return i.ID == "" && i.AccountID == "" && i.Value == "" && i.Name == "" && i.DisplayName == "" && i.Key == ""
}

// Matches reports whether any identifier present on both sides is equal, ignoring case.
func (i standardIdentifiers) Matches(other standardIdentifiers) bool {
	eq := func(a, b string) bool { return a != "" && strings.EqualFold(a, b) }
	return eq(i.ID, other.ID) || eq(i.AccountID, other.AccountID) || eq(i.Value, other.Value) ||
		eq(i.Name, other.Name) || eq(i.DisplayName, other.DisplayName) || eq(i.Key, other.Key)
}

// matchesAny reports whether s equals any identifier present in i, ignoring case.
func (i standardIdentifiers) matchesAny(s string) bool {
	return i.Matches(standardIdentifiers{ID: s, AccountID: s, Value: s, Name: s, DisplayName: s, Key: s})
}

func getStandardIDs(v any) (standardIdentifiers, error) {
	return atlassian.CoerceViaJSONTo[standardIdentifiers](v)
}

func attachmentToFile(connectionName string, attachment *models.IssueAttachmentScheme) *scriptrt.File {
	return scriptrt.NewFileWithSize(
		attachment.Filename,
		fmt.Sprintf("%s:%s", ModuleName, connectionName),
		attachment.Content,
		int64(attachment.Size))
}

func isMediaNodeWithID(n *models.CommentNodeScheme) bool {
	if n.Type != "media" {
		return false
	}
	t, _ := n.Attrs["type"].(string)
	return t == "file" || t == "image"
}

func commentNodeMediaIDs(node *models.CommentNodeScheme) []string {
	mediaIDs := make(map[string]struct{})
	var visit func(n *models.CommentNodeScheme)
	visit = func(n *models.CommentNodeScheme) {
		if isMediaNodeWithID(n) {
			if s, ok := n.Attrs["id"].(string); ok {
				mediaIDs[s] = struct{}{}
			}
		}
		for _, c := range n.Content {
			visit(c)
		}
	}
	visit(node)
	return slices.Collect(wfutil.DeterministicKeys(mediaIDs))
}

func visitCommentMediaNodes(node *models.CommentNodeScheme, fn func(n *models.CommentNodeScheme)) {
	var visit func(n *models.CommentNodeScheme)
	visit = func(n *models.CommentNodeScheme) {
		if isMediaNodeWithID(n) {
			fn(n)
		}
		for _, c := range n.Content {
			visit(c)
		}
	}
	visit(node)
}
