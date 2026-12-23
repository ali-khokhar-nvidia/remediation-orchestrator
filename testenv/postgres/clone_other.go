// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build !darwin

package postgres

// CloneableTemplate returns template, because only macOS clones it.
func CloneableTemplate(template, _ string) (string, error) {
	return template, nil
}

func cloneTemplate(_, _ string) (bool, error) {
	return false, nil
}
