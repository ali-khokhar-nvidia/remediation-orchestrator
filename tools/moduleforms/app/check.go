// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package app writes the onboarding form of every module config that carries
// a //moduleforms:title directive. Each form is a ConfigDescriptor method in
// form_generated.go beside its config, built from the fields, their toml keys,
// their form tags and their doc comments.
package app

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
)

// Tree is the source tree one binary owns. The public binary owns the public
// modules and a private wrapper owns the private ones, so no form file has two
// writers.
type Tree struct {
	Dir        string // the modules directory, relative to the workspace root
	ImportPath string // the import path of Dir, which resolves a config's imports of other packages in the tree
	Header     string // the license header of every form file in the tree
	Regenerate string // the commands that bring the tree's forms up to date
}

// finding is one broken rule or stale form file, printed as "pos: message".
type finding struct {
	pos     string
	message string
}

// String has a value receiver because Run prints finding values.
func (f finding) String() string { return f.pos + ": " + f.message }

// change replaces the form file at path with content, or deletes the file
// when content is nil.
type change struct {
	path    string
	content []byte
	reason  string
}

// Run writes the tree's form files, or with --check reports the stale ones
// and writes nothing. It returns 0 when every form is current, 1 on a broken
// rule or, under --check, a stale form, and 2 on a usage, read or parse
// error.
func Run(tree Tree, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("moduleforms", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("root", "", "workspace root, which defaults to BUILD_WORKSPACE_DIRECTORY under bazel run")
	check := flags.Bool("check", false, "report a stale form instead of writing it")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *root == "" {
		*root = os.Getenv("BUILD_WORKSPACE_DIRECTORY")
	}
	if *root == "" {
		fmt.Fprintln(stderr, "moduleforms: --root is required when not invoked via bazel run")
		return 2
	}
	changes, findings, err := generate(os.DirFS(*root), tree)
	if err != nil {
		fmt.Fprintln(stderr, "moduleforms:", err)
		return 2
	}
	for _, c := range changes {
		if *check {
			findings = append(findings, finding{pos: c.path, message: c.reason + " " + tree.Regenerate})
			continue
		}
		if err := apply(filepath.Join(*root, filepath.FromSlash(c.path)), c.content); err != nil {
			fmt.Fprintln(stderr, "moduleforms:", err)
			return 2
		}
		verb := "wrote"
		if c.content == nil {
			verb = "deleted"
		}
		fmt.Fprintf(stdout, "moduleforms: %s %s\n", verb, c.path)
	}
	for _, f := range findings {
		fmt.Fprintln(stdout, f)
	}
	if len(findings) > 0 {
		return 1
	}
	return 0
}

// generate returns the form file changes the tree needs and the rules it
// breaks. A package that breaks a rule keeps its current form file.
func generate(fsys fs.FS, tree Tree) ([]change, []finding, error) {
	pkgs, err := loadPackages(fsys, tree.Dir)
	if err != nil {
		return nil, nil, err
	}
	gens, forms := buildForms(pkgs, tree)
	var changes []change
	var findings []finding
	// Each config that embeds a broken shared struct reports it, so the same
	// finding can come from several packages.
	seen := map[finding]bool{}
	for i, g := range gens {
		if len(g.findings) > 0 {
			for _, f := range g.findings {
				if !seen[f] {
					seen[f] = true
					findings = append(findings, f)
				}
			}
			continue
		}
		c, ok, err := planChange(g.pkg, tree.Header, forms[i])
		if err != nil {
			return nil, nil, err
		}
		if ok {
			changes = append(changes, c)
		}
	}
	return changes, findings, nil
}

// planChange compares a package's form file with what its forms render to.
func planChange(p *pkg, header string, forms []form) (change, bool, error) {
	file := path.Join(p.dir, formFile)
	if len(forms) == 0 {
		return change{path: file, reason: "no config in this package has a title, so the form file must go."}, p.form != nil, nil
	}
	want, err := render(header, p.name, forms)
	if err != nil {
		return change{}, false, err
	}
	switch {
	case p.form == nil:
		return change{path: file, content: want, reason: "the form file is missing."}, true, nil
	case !bytes.Equal(p.form, want):
		return change{path: file, content: want, reason: "the form file is stale."}, true, nil
	}
	return change{}, false, nil
}

func apply(p string, content []byte) error {
	if content == nil {
		return os.Remove(p)
	}
	return os.WriteFile(p, content, 0o644)
}
