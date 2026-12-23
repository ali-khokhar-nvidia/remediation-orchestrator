// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"path/filepath"
	"testing"
)

func TestCloneTemplate(t *testing.T) {
	want := map[string]bool{"PostgreSQL": true, "Bazel": false, "sandbox": false}
	for name, template := range templates(t) {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			cloned, err := cloneTemplate(template, filepath.Join(root, "database"))
			if err != nil {
				t.Fatal(err)
			}
			if cloned != want[name] {
				t.Errorf("cloned = %t, want %t", cloned, want[name])
			}
			cloneable, err := CloneableTemplate(template, root)
			if err != nil {
				t.Fatal(err)
			}
			if cloned, err = cloneTemplate(cloneable, filepath.Join(root, "from copy")); err != nil || !cloned {
				t.Errorf("cloning the prepared template: cloned = %t, error = %v", cloned, err)
			}
		})
	}
}
