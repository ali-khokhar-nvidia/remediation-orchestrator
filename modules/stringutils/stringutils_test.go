// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package stringutils

import (
	"testing"

	"golang.org/x/text/language"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

func Test_ParseLanguage(t *testing.T) {
	testCases := []struct {
		input string
		want  language.Tag
	}{
		{
			input: "fr",
			want:  language.French,
		},
		{
			input: "en-US",
			want:  language.AmericanEnglish,
		},
		{
			input: "french",
			want:  language.English,
		},
		{
			input: "XY",
			want:  language.English,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.input, func(t *testing.T) {
			got := parseLanguage(tc.input)
			if got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func Test_StringifyTuple(t *testing.T) {
	tuple := starvalue.Tuple{starvalue.String("Hello World!"), starvalue.Float(12.24), starvalue.MakeInt(101)}

	strOutput := stringifyTuple(tuple)

	expectedOutput := "(Hello World!, 12.24, 101)"
	if strOutput != expectedOutput {
		t.Errorf("String outputs should have been: %s, but was %s", expectedOutput, strOutput)
	}
}

func Test_StringifyTuple_Recursive(t *testing.T) {
	tuple := starvalue.Tuple{starvalue.MakeInt(101), starvalue.Tuple{starvalue.MakeInt(202), starvalue.Tuple{starvalue.MakeInt(303)}}}

	strOutput := stringifyTuple(tuple)

	expectedOutput := "(101, (202, (303)))"
	if strOutput != expectedOutput {
		t.Errorf("String outputs should have been: %s, but was %s", expectedOutput, strOutput)
	}
}
