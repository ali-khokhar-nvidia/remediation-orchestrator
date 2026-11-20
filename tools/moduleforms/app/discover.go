// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
)

// formFile is the one file the tool owns in a package. It holds the
// ConfigDescriptor method of every titled config in the package.
const formFile = "form_generated.go"

// pkg is one Go package under a modules directory, read without its tests
// and without its form file.
type pkg struct {
	dir        string
	importPath string
	name       string
	fset       *token.FileSet
	files      []*ast.File
	form       []byte                     // the current form file, nil when there is none
	types      map[string]typeDecl        // package-level types by name
	methods    map[string]map[string]bool // method names by receiver type name
}

// typeDecl is a package-level type declaration. doc is the comment go/ast
// attaches to the spec, or to the declaration when it has no parentheses.
type typeDecl struct {
	spec *ast.TypeSpec
	doc  *ast.CommentGroup
	file *ast.File
}

// loadPackages parses every package under dir in fsys, sorted by directory.
func loadPackages(fsys fs.FS, dir string) ([]*pkg, error) {
	byDir := map[string]*pkg{}
	err := fs.WalkDir(fsys, dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		src, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		pk := byDir[path.Dir(p)]
		if pk == nil {
			pk = &pkg{dir: path.Dir(p), fset: token.NewFileSet()}
			byDir[pk.dir] = pk
		}
		if name == formFile {
			pk.form = src
			return nil
		}
		f, err := parser.ParseFile(pk.fset, p, src, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return fmt.Errorf("parse %s: %w", p, err)
		}
		pk.name = f.Name.Name
		pk.files = append(pk.files, f)
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read %s (run from the workspace root or pass --root): %w", dir, err)
	}
	if err != nil {
		return nil, err
	}
	pkgs := make([]*pkg, 0, len(byDir))
	for _, d := range slices.Sorted(maps.Keys(byDir)) {
		byDir[d].index()
		pkgs = append(pkgs, byDir[d])
	}
	return pkgs, nil
}

func (p *pkg) index() {
	p.types = map[string]typeDecl{}
	p.methods = map[string]map[string]bool{}
	for _, f := range p.files {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				if d.Tok != token.TYPE {
					continue
				}
				for _, s := range d.Specs {
					spec := s.(*ast.TypeSpec)
					doc := spec.Doc
					if doc == nil && !d.Lparen.IsValid() {
						doc = d.Doc
					}
					p.types[spec.Name.Name] = typeDecl{spec: spec, doc: doc, file: f}
				}
			case *ast.FuncDecl:
				if recv := receiverName(d); recv != "" {
					if p.methods[recv] == nil {
						p.methods[recv] = map[string]bool{}
					}
					p.methods[recv][d.Name.Name] = true
				}
			}
		}
	}
}

// receiverName returns the type a method is declared on, or "" for a plain
// function.
func receiverName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return ""
	}
	t := fd.Recv.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	if id, ok := t.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}
