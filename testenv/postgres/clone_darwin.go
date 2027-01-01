// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// cloneableTemplate copies template into directory in the form clone needs.
// Bazel builds links or read-only files: a clone of links would write to the
// template, and PostgreSQL would not start on a clone of read-only files.
func cloneableTemplate(template, directory string) (string, error) {
	parent, err := os.MkdirTemp(directory, "maestro-postgres-template-")
	if err != nil {
		return "", err
	}
	// Clones keep the modification times that newDataDirectory sets.
	data, err := newDataDirectory(template, filepath.Join(parent, "data"), copyTemplate)
	if err != nil {
		return "", errors.Join(err, os.RemoveAll(parent))
	}
	return data.path, nil
}

// clone reports whether it created destination, a file or a folder, as a
// copy-on-write clone of source.
//
// Endpoint security software inspects each file operation, and copying a
// template takes thousands. Apple discourages clonefile for folders in favor of
// copyfile, but copyfile clones file by file and so keeps most of that cost.
func clone(source, destination string) (bool, error) {
	err := unix.Clonefile(source, destination, 0)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EXDEV) {
		return false, nil
	}
	return err == nil, err
}
