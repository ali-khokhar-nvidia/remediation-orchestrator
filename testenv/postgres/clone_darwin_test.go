// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestCloneTemplate(t *testing.T) {
	probe := filepath.Join(t.TempDir(), "probe")
	if err := os.WriteFile(probe, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Clonefile(probe, probe+"-clone", 0); errors.Is(err, unix.ENOTSUP) {
		t.Skip("the temporary folder is on a disk that can't clone files")
	} else if err != nil {
		t.Fatal(err)
	}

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
