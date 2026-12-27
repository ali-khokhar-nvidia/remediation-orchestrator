// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

func TestNvlinkDomain_Attrs(t *testing.T) {
	testNvlinkDomain := &NvlinkDomain{
		Id:   "domain-1",
		Name: "test-domain",
		Members: []DcimDevice{{
			Id:   "device-1",
			Name: "test-device-1",
		}},
		Status: Status{Id: "active", Name: "Active"},
		Tags:   []Tag{{Id: "tag1", Name: "test-tag"}},
	}
	attrs := testNvlinkDomain.Attrs()
	tests := []struct {
		key    string
		expect string
	}{
		{"id", testNvlinkDomain.Id},
		{"object_type", testNvlinkDomain.ObjectType},
		{"name", testNvlinkDomain.Name},
		{"status", testNvlinkDomain.Status.Name},
	}
	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			starVal, err := scriptrt.ToStarValue(nil, attrs[tt.key], tt.key)
			if err != nil {
				t.Fatalf("ToStarValue failed: %v", err)
			}
			str, ok := starVal.(starvalue.String)
			if !ok {
				t.Fatalf("expected a Starlark string for key %s, got %T", tt.key, starVal)
			}
			if string(str) != tt.expect {
				t.Errorf("%s: got %q, want %q", tt.key, str, tt.expect)
			}
		})
	}

	t.Run("tags", func(t *testing.T) {
		starVal, err := scriptrt.ToStarValue(nil, attrs["tags"], "tags")
		if err != nil {
			t.Fatalf("ToStarValue failed: %v", err)
		}
		lst, ok := starVal.(*starvalue.List)
		if !ok {
			t.Fatalf("expected a Starlark list for tags, got %T", starVal)
		}
		expectTags := make([]string, len(testNvlinkDomain.Tags))
		for i, tag := range testNvlinkDomain.Tags {
			expectTags[i] = tag.Name
		}
		if lst.Len() != len(expectTags) {
			t.Fatalf("tags: got %d, want %d", lst.Len(), len(expectTags))
		}
		for i, want := range expectTags {
			str, ok := lst.Index(i).(starvalue.String)
			if !ok {
				t.Errorf("tags[%d]: expected a Starlark string, got %T", i, lst.Index(i))
				continue
			}
			if string(str) != want {
				t.Errorf("tags[%d]: got %q, want %q", i, str, want)
			}
		}
	})
}
