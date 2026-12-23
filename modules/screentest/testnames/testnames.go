// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package testnames holds the naming rule for screen test entrypoints. It lives apart from both
// screentest and screentest/pipeline because both need it: screentest names entrypoints when it
// registers them, and the pipeline store normalizes a reset's test target against the same rule
// before matching recorded history.
package testnames

import "strings"

// ScreenTestEntrypointPrefix is the prefix that distinguishes a screen test entrypoint from a
// regular one. It is added when a script registers the test.
const ScreenTestEntrypointPrefix = "screen_test_"

// NormalizeTestWorkflowName returns the entrypoint-prefixed form of a screen test workflow name.
// Screen test history records the prefixed form and a reset cutoff is matched against that
// history by exact string equality, so a value that skips this matches nothing. It is idempotent,
// so a caller that already normalized loses nothing by passing through it.
func NormalizeTestWorkflowName(workflowName string) string {
	if strings.HasPrefix(workflowName, ScreenTestEntrypointPrefix) {
		return workflowName
	}
	return ScreenTestEntrypointPrefix + workflowName
}
