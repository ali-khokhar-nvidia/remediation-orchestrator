// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
)

const directivePrefix = "//moduleforms:"

// generator builds the forms of one package and records every rule the
// package breaks, including those in the structs its configs embed or nest
// from other packages of the tree.
type generator struct {
	pkg      *pkg
	byImport map[string]*pkg // every package of the tree, by import path
	// reached holds every struct a titled config reaches, across the tree, so
	// a form tag elsewhere is known to change nothing.
	reached  map[*ast.StructType]bool
	findings []finding
}

// scope is where a struct's field types resolve: the package that declares
// the struct and the file whose imports those types name.
type scope struct {
	pkg  *pkg
	file *ast.File
}

func (g *generator) addf(pos token.Pos, format string, args ...any) {
	g.addfIn(g.pkg, pos, format, args...)
}

// addfIn records a finding at a position in p, which is another package when
// the finding is in a struct a config embeds from there.
func (g *generator) addfIn(p *pkg, pos token.Pos, format string, args ...any) {
	at := p.fset.Position(pos)
	g.findings = append(g.findings, finding{pos: fmt.Sprintf("%s:%d", at.Filename, at.Line), message: fmt.Sprintf(format, args...)})
}

// buildForms builds the forms of every package in the tree. Tags on a struct
// no config reaches are reported only once every package has built its
// forms, since a config can reach a struct in another package.
func buildForms(pkgs []*pkg, tree Tree) ([]*generator, [][]form) {
	byImport := map[string]*pkg{}
	for _, p := range pkgs {
		p.importPath = path.Join(tree.ImportPath, strings.TrimPrefix(p.dir, tree.Dir))
		byImport[p.importPath] = p
	}
	reached := map[*ast.StructType]bool{}
	gens := make([]*generator, len(pkgs))
	forms := make([][]form, len(pkgs))
	for i, p := range pkgs {
		gens[i] = &generator{pkg: p, byImport: byImport, reached: reached}
		forms[i] = gens[i].forms()
	}
	for _, g := range gens {
		g.checkUnreachedTags()
	}
	return gens, forms
}

// forms walks the types in name order. Map order would shuffle the generated
// methods and the findings between runs, and --check compares the form file
// byte for byte.
func (g *generator) forms() []form {
	var out []form
	docs := map[*ast.CommentGroup]bool{}
	for _, name := range slices.Sorted(maps.Keys(g.pkg.types)) {
		decl := g.pkg.types[name]
		docs[decl.doc] = true
		title, summary := g.directives(decl.doc)
		if title == "" {
			continue
		}
		if st, ok := decl.spec.Type.(*ast.StructType); ok {
			g.reached[st] = true
		}
		if f, ok := g.form(name, decl, title, summary); ok {
			out = append(out, f)
		}
	}
	g.checkStrayDirectives(docs)
	return out
}

// directives reports a malformed directive instead of skipping it, since a
// skipped title leaves the config without a form and nothing says why.
func (g *generator) directives(doc *ast.CommentGroup) (title, summary string) {
	if doc == nil {
		return "", ""
	}
	var summaryPos token.Pos
	seen := map[string]bool{}
	for _, c := range doc.List {
		rest, ok := strings.CutPrefix(c.Text, directivePrefix)
		if !ok {
			continue
		}
		key, value := cutSpace(rest)
		value = strings.TrimSpace(value)
		switch {
		case key != "title" && key != "summary":
			g.addf(c.Pos(), "unknown directive %s%s. moduleforms reads title and summary.", directivePrefix, key)
		case seen[key]:
			g.addf(c.Pos(), "%s%s already appears in this doc comment. Keep one.", directivePrefix, key)
		case value == "":
			g.addf(c.Pos(), "%s%s needs text after it.", directivePrefix, key)
		case key == "title":
			title = value
		default:
			summary, summaryPos = value, c.Pos()
		}
		seen[key] = true
	}
	if summary != "" && !seen["title"] {
		g.addf(summaryPos, "%ssummary needs a %stitle in the same doc comment.", directivePrefix, directivePrefix)
	}
	return title, summary
}

// checkStrayDirectives reports the directives nothing reads: one in any
// comment other than a type's doc, such as one split from its type by a blank
// line, and one written with a space after the slashes or with capitals.
func (g *generator) checkStrayDirectives(docs map[*ast.CommentGroup]bool) {
	for _, f := range g.pkg.files {
		for _, cg := range f.Comments {
			for _, c := range cg.List {
				rest, ok := strings.CutPrefix(c.Text, directivePrefix)
				switch {
				case ok && !docs[cg]:
					key, _ := cutSpace(rest)
					g.addf(c.Pos(), "%s%s is not in a type's doc comment, so nothing reads it. Put it directly above the type's name, with no blank line between and inside the parentheses of a grouped declaration.", directivePrefix, key)
				case !ok && looksLikeDirective(c.Text):
					g.addf(c.Pos(), "a directive is written %s<key>, with no space after // and in lower case, so nothing reads this one.", directivePrefix)
				}
			}
		}
	}
}

// looksLikeDirective reports whether a comment reads as a moduleforms
// directive once spaces after the slashes and letter case are ignored.
func looksLikeDirective(text string) bool {
	body := strings.TrimLeft(strings.TrimPrefix(text, "//"), " \t")
	name := strings.TrimPrefix(directivePrefix, "//")
	return len(body) >= len(name) && strings.EqualFold(body[:len(name)], name)
}

// form checks that a titled type can carry a generated method and maps its
// fields.
func (g *generator) form(name string, decl typeDecl, title, summary string) (form, bool) {
	spec := decl.spec
	switch {
	case spec.Assign.IsValid():
		g.addf(spec.Pos(), "%s is an alias, and a method can only be declared in its type's own package. Put the title on the aliased type.", name)
		return form{}, false
	case g.pkg.methods[name]["ConfigDescriptor"]:
		g.addf(spec.Pos(), "%s has a hand-written ConfigDescriptor method. Remove the title or the method.", name)
		return form{}, false
	case g.pkg.methods[name]["SingleTenantOnly"]:
		g.addf(spec.Pos(), "%s is single-tenant only, so onboarding never offers it. Remove the title.", name)
		return form{}, false
	}
	st, ok := spec.Type.(*ast.StructType)
	if !ok {
		g.addf(spec.Pos(), "%s is not a struct, so it has no fields for a form.", name)
		return form{}, false
	}
	if parent := g.nestingStruct(name); parent != "" {
		g.addf(spec.Pos(), "%s is a table inside %s, and onboarding reads the form of the module's config only. Remove the title and keep this table in a hand-written form.", name, parent)
		return form{}, false
	}
	f := form{typeName: name, title: title, summary: summary}
	f.fields = g.fields(scope{g.pkg, decl.file}, st, "", &f)
	return f, true
}

// nestingStruct returns the first struct in the package, by name, with a field
// of type name, directly or through a pointer, slice or map value. Unexported
// fields are skipped: TOML never decodes them, and a module's runtime struct
// keeps its config in one.
func (g *generator) nestingStruct(name string) string {
	for _, parent := range slices.Sorted(maps.Keys(g.pkg.types)) {
		st, ok := g.pkg.types[parent].spec.Type.(*ast.StructType)
		if !ok {
			continue
		}
		for _, f := range st.Fields.List {
			if decodable(f) && isIdent(elemType(f.Type), name) {
				return parent
			}
		}
	}
	return ""
}

// elemType unwraps the pointers, slices and map values around a field type.
func elemType(expr ast.Expr) ast.Expr {
	for {
		switch t := expr.(type) {
		case *ast.StarExpr:
			expr = t.X
		case *ast.ArrayType:
			expr = t.Elt
		case *ast.MapType:
			expr = t.Value
		default:
			return expr
		}
	}
}

// decodable reports whether TOML can decode into the field: it is embedded or
// has an exported name.
func decodable(f *ast.Field) bool {
	if len(f.Names) == 0 {
		return true
	}
	return slices.ContainsFunc(f.Names, (*ast.Ident).IsExported)
}

// checkUnreachedTags reports form tags on structs that no titled config
// reaches, since those tags change nothing.
func (g *generator) checkUnreachedTags() {
	for _, name := range slices.Sorted(maps.Keys(g.pkg.types)) {
		st, ok := g.pkg.types[name].spec.Type.(*ast.StructType)
		if !ok || g.reached[st] {
			continue
		}
		for _, f := range st.Fields.List {
			if _, ok := structTag(f).Lookup("form"); ok {
				g.addf(f.Pos(), "form tag in %s, which is not a titled config. Title %s if it is the module's config, or remove the tag.", name, name)
			}
		}
	}
}

// fields maps the fields of st, in declaration order, as BurntSushi/toml
// decodes them. An embedded struct's fields join st's in place. A nested
// struct becomes a labelled group in into, its paths under the nested
// table's key, and prefix is that table's dotted path inside a group.
func (g *generator) fields(sc scope, st *ast.StructType, prefix string, into *form) []formField {
	direct := directPaths(st, prefix)
	var out []formField
	for _, f := range st.Fields.List {
		tag := structTag(f)
		opts, err := parseOptions(tag.Get("form"))
		if err != nil {
			g.addfIn(sc.pkg, f.Pos(), "%v.", err)
			continue
		}
		if opts.skip {
			continue
		}
		if len(f.Names) == 0 {
			// A promoted field loses to a direct field with the same key in the
			// decoder, so a control for it would set nothing.
			for _, ff := range g.embedded(sc, f, tomlKey(tag, ""), prefix, opts, into) {
				if !direct[ff.path] {
					out = append(out, ff)
				}
			}
			continue
		}
		for _, name := range f.Names {
			key := tomlKey(tag, name.Name)
			if !name.IsExported() || key == "-" {
				continue
			}
			if nested, nsc, ok := g.resolveStruct(sc, f.Type); ok {
				g.nested(sc, nsc, nested, name, prefix+key, opts, into)
				continue
			}
			ff, err := g.field(sc, f, name.Name, prefix+key, opts)
			if err != nil {
				g.addfIn(sc.pkg, name.Pos(), "field %s %v", name.Name, err)
				continue
			}
			out = append(out, ff)
		}
	}
	return out
}

// directPaths returns the paths st's own named fields decode into, form tag
// or not, since the decoder fills them either way.
func directPaths(st *ast.StructType, prefix string) map[string]bool {
	paths := map[string]bool{}
	for _, f := range st.Fields.List {
		tag := structTag(f)
		for _, name := range f.Names {
			if key := tomlKey(tag, name.Name); name.IsExported() && key != "-" {
				paths[prefix+key] = true
			}
		}
	}
	return paths
}

// embedded returns the fields of an embedded struct, which the TOML decoder
// reads from the embedding table itself unless the field names a key.
func (g *generator) embedded(sc scope, f *ast.Field, key, prefix string, opts options, into *form) []formField {
	typeName := types.ExprString(f.Type)
	est, esc, ok := g.resolveStruct(sc, f.Type)
	if !ok {
		g.addfIn(sc.pkg, f.Pos(), "embedded field %s has no form type."+errSkip, typeName)
		return nil
	}
	g.reached[est] = true
	if key != "" {
		g.addfIn(sc.pkg, f.Pos(), "embedded field %s has the toml key %s, so it decodes as a nested table. Give the field a name."+errSkip, typeName, strconv.Quote(key))
		return nil
	}
	if opts.fieldOnly() || opts.label != "" {
		g.addfIn(sc.pkg, f.Pos(), "embedded field %s has form options, but its fields join the form one by one. Tag those fields instead.", typeName)
		return nil
	}
	return g.fields(esc, est, prefix, into)
}

// nested adds the group of a struct field. A group holds fields only, since a
// form shows groups one after another with no place for a group inside a
// group.
func (g *generator) nested(sc, nsc scope, st *ast.StructType, name *ast.Ident, path string, opts options, into *form) {
	g.reached[st] = true
	if strings.Contains(path, ".") {
		g.addfIn(sc.pkg, name.Pos(), "field %s is a table inside the table %s, and a form group cannot hold another group."+errSkip, name.Name, path[:strings.LastIndex(path, ".")])
		return
	}
	if opts.fieldOnly() {
		g.addfIn(sc.pkg, name.Pos(), "field %s is a group, which takes only a label. Put required, secret and duration on the group's fields.", name.Name)
		return
	}
	group := formGroup{label: label(name.Name)}
	if opts.label != "" {
		group.label = opts.label
	}
	// Collect the group's fields before adding it, so an empty one is never
	// shown.
	group.fields = g.fields(nsc, st, path+".", into)
	if len(group.fields) > 0 {
		into.groups = append(into.groups, group)
	}
}

// resolveStruct returns the struct a field type names, in this package or
// in another package of the tree, with the scope its own fields resolve in.
func (g *generator) resolveStruct(sc scope, expr ast.Expr) (*ast.StructType, scope, bool) {
	var p *pkg
	var name string
	switch t := expr.(type) {
	case *ast.Ident:
		p, name = sc.pkg, t.Name
	case *ast.SelectorExpr:
		if x, ok := t.X.(*ast.Ident); ok {
			p, name = g.imported(sc.file, x.Name), t.Sel.Name
		}
	}
	if p == nil {
		return nil, scope{}, false
	}
	decl, ok := p.types[name]
	// A struct that decodes itself is one value to the TOML decoder, so its
	// fields are not keys a form can set.
	if m := p.methods[name]; !ok || m["UnmarshalText"] || m["UnmarshalTOML"] {
		return nil, scope{}, false
	}
	st, ok := decl.spec.Type.(*ast.StructType)
	return st, scope{p, decl.file}, ok
}

// imported returns the package of the tree that file imports under local, or
// nil when local names a package outside the tree.
func (g *generator) imported(file *ast.File, local string) *pkg {
	for _, imp := range file.Imports {
		// go/parser accepted the literal, so it unquotes.
		importPath, _ := strconv.Unquote(imp.Path.Value)
		p := g.byImport[importPath]
		if p == nil {
			continue
		}
		name := p.name
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == local {
			return p
		}
	}
	return nil
}

func (g *generator) field(sc scope, f *ast.Field, name, key string, opts options) (formField, error) {
	typ, err := g.formType(sc, f.Type)
	if err != nil {
		return formField{}, err
	}
	if opts.duration {
		if typ != typeText {
			return formField{}, errors.New(`is not a string, and form:"duration" marks a string that holds a Go duration. Remove duration from the tag.`)
		}
		typ = typeDuration
	}
	if opts.secret && typ != typeText {
		return formField{}, fmt.Errorf(`is a %s field, and form:"secret" marks a text field that holds a credential. Remove secret from the tag.`, typ)
	}
	help, err := helpText(f, name)
	if err != nil {
		return formField{}, err
	}
	ff := formField{path: key, label: label(name), typ: typ, help: help, required: opts.required}
	if opts.label != "" {
		ff.label = opts.label
	}
	if opts.secret {
		ff.placeholder = secretHint(g.pkg.name, key)
	}
	return ff, nil
}

// formType returns the form type for a field's Go type. A named type
// declared in the package maps by its underlying type.
func (g *generator) formType(sc scope, expr ast.Expr) (string, error) {
	switch t := expr.(type) {
	case *ast.Ident:
		return g.namedType(sc, t.Name)
	case *ast.StarExpr:
		return g.pointerType(sc, t.X)
	case *ast.SelectorExpr:
		if isTimeDuration(sc.file, t) {
			return typeDuration, nil
		}
	case *ast.ArrayType:
		if t.Len == nil && isIdent(t.Elt, "string") {
			return typeTextList, nil
		}
	case *ast.MapType:
		if isIdent(t.Key, "string") && isIdent(t.Value, "string") {
			return typeKeyValueMap, nil
		}
	}
	return "", fmt.Errorf("has type %s, which no form type holds."+errSkip, types.ExprString(expr))
}

func (g *generator) namedType(sc scope, name string) (string, error) {
	switch name {
	case "string":
		return typeText, nil
	case "bool":
		return typeCheckbox, nil
	case "int", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32", "uint64", "float32", "float64":
		return typeNumber, nil
	}
	decl, ok := sc.pkg.types[name]
	if !ok {
		return "", fmt.Errorf("has type %s, which no form type holds."+errSkip, name)
	}
	if m := sc.pkg.methods[name]; m["UnmarshalText"] || m["UnmarshalTOML"] {
		return "", fmt.Errorf("has type %s, which decodes itself, so no form type knows what it accepts."+errSkip, name)
	}
	typ, err := g.formType(scope{sc.pkg, decl.file}, decl.spec.Type)
	if err != nil {
		return "", fmt.Errorf("has type %s, which no form type holds."+errSkip, name)
	}
	return typ, nil
}

func (g *generator) pointerType(sc scope, elem ast.Expr) (string, error) {
	if g.isStruct(sc, elem) {
		return "", fmt.Errorf("is a *%s table whose presence turns a feature on, so filling one of its fields would switch the feature on."+errSkip, types.ExprString(elem))
	}
	typ, err := g.formType(sc, elem)
	if err == nil && typ == typeCheckbox {
		return typeTristate, nil
	}
	if err == nil && typ == typeNumber {
		return typeNumber, nil
	}
	return "", fmt.Errorf("has type *%s, which no form type holds."+errSkip, types.ExprString(elem))
}

// isStruct reports whether expr is a struct, or names one declared in the
// package.
func (g *generator) isStruct(sc scope, expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.StructType:
		return true
	case *ast.Ident:
		decl, ok := sc.pkg.types[t.Name]
		return ok && g.isStruct(sc, decl.spec.Type)
	}
	return false
}
