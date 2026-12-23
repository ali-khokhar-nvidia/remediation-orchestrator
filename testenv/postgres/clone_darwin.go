// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package postgres

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// CloneableTemplate copies template into directory in the form Start can clone.
// It is for callers that start many databases from a template Bazel built,
// which holds links or read-only files. The caller owns directory.
func CloneableTemplate(template, directory string) (string, error) {
	parent, err := os.MkdirTemp(directory, "maestro-postgres-template-")
	if err != nil {
		return "", err
	}
	path := filepath.Join(parent, "data")
	return path, copyFiles(template, path)
}

// cloneTemplate reports whether it created database as a copy-on-write clone.
//
// Endpoint security software inspects each file operation, and copying a
// template takes thousands. Apple discourages clonefile for folders in favor of
// copyfile, but copyfile clones file by file and so keeps most of that cost.
func cloneTemplate(template, database string) (bool, error) {
	// PostgreSQL's own files have this mode. A clone of links would write to the
	// template, and a clone of read-only files would not start.
	version, err := os.Lstat(filepath.Join(template, "PG_VERSION"))
	if err != nil || version.Mode() != 0o600 {
		return false, nil //nolint:nilerr // Copying reports what is wrong with the template.
	}
	err = unix.Clonefile(template, database, 0)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EXDEV) {
		return false, nil
	}
	return err == nil, err
}
