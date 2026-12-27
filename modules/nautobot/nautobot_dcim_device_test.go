// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

func TestDcimDevice_Attrs(t *testing.T) {
	testDcimDevice := &DcimDevice{
		Id:     "device-1",
		Name:   "test-device-1",
		Role:   Role{Name: "test-role"},
		Status: Status{Id: "active", Name: "Active"},
		Tags:   []Tag{{Id: "tag1", Name: "test-tag"}},
	}
	attrs := testDcimDevice.Attrs()
	tests := []struct {
		key    string
		expect string
	}{
		{"id", testDcimDevice.Id},
		{"object_type", testDcimDevice.ObjectType},
		{"name", testDcimDevice.Name},
		{"role", testDcimDevice.Role.Name},
		{"status", testDcimDevice.Status.Name},
		{"serial", testDcimDevice.Serial},
		{"instance_id", testDcimDevice.CustomFields.ResourceInfo.Id},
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
		expectTags := make([]string, len(testDcimDevice.Tags))
		for i, tag := range testDcimDevice.Tags {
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
