// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package shellquote

import "testing"

func TestQuote(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{
			name:  "plain",
			value: "artifact_tool",
			want:  "'artifact_tool'",
		},
		{
			name:  "spaces",
			value: "/tmp/artifact tool",
			want:  "'/tmp/artifact tool'",
		},
		{
			name:  "single quote",
			value: "/tmp/artifact_tool/a'b",
			want:  `'/tmp/artifact_tool/a'\''b'`,
		},
		{
			name:  "command substitution",
			value: "/tmp/artifact_tool/$(whoami)",
			want:  "'/tmp/artifact_tool/$(whoami)'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Quote(tt.value); got != tt.want {
				t.Fatalf("Quote(%q) = %q, want %q", tt.value, got, tt.want)
			}
		})
	}
}

func TestJoin(t *testing.T) {
	tests := []struct {
		name    string
		command string
		args    []string
		want    string
	}{
		{name: "args", command: "run() { echo \"$1\"; }; run", args: []string{"a b", "it's"}, want: `run() { echo "$1"; }; run 'a b' 'it'\''s'`},
		{name: "empty arg", command: "printf %s", args: []string{""}, want: "printf %s ''"},
		{name: "no args", command: "uptime", want: "uptime "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Join(tt.command, tt.args); got != tt.want {
				t.Fatalf("Join(%q, %q) = %q, want %q", tt.command, tt.args, got, tt.want)
			}
		})
	}
}
