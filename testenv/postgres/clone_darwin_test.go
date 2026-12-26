// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestCloneableTemplate(t *testing.T) {
	probe := filepath.Join(t.TempDir(), "probe")
	if err := os.WriteFile(probe, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Clonefile(probe, probe+"-clone", 0); errors.Is(err, unix.ENOTSUP) {
		t.Skip("the temporary folder is on a disk that can't clone files")
	} else if err != nil {
		t.Fatal(err)
	}
	for form, template := range templates(t) {
		t.Run(form, func(t *testing.T) {
			root := t.TempDir()
			copied, cloned := filepath.Join(root, "copied"), filepath.Join(root, "cloned")
			if err := copyTemplate(template, copied); err != nil {
				t.Fatal(err)
			}
			cloneable, err := cloneableTemplate(template, root)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := clone(cloneable, cloned); err != nil || !ok {
				t.Fatalf("clone = %t, %v", ok, err)
			}
			if got, want := contents(t, cloned), contents(t, copied); !maps.Equal(got, want) {
				t.Errorf("cloned %v, want %v", got, want)
			}
		})
	}
}
