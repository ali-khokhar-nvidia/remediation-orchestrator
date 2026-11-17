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
	"slices"
	"strings"
)

const directivePrefix = "//moduleforms:"

// generator builds the forms of one package and records every rule the
// package breaks.
type generator struct {
	pkg      *pkg
	findings []finding
}

func (g *generator) addf(pos token.Pos, format string, args ...any) {
	p := g.pkg.fset.Position(pos)
	g.findings = append(g.findings, finding{pos: fmt.Sprintf("%s:%d", p.Filename, p.Line), message: fmt.Sprintf(format, args...)})
}

// forms walks the types in name order. Map order would shuffle the generated
// methods and the findings between runs, and --check compares the form file
// byte for byte.
func (g *generator) forms() []form {
	var out []form
	titled := map[string]bool{}
	docs := map[*ast.CommentGroup]bool{}
	for _, name := range slices.Sorted(maps.Keys(g.pkg.types)) {
		decl := g.pkg.types[name]
		docs[decl.doc] = true
		title, summary := g.directives(decl.doc)
		if title == "" {
			continue
		}
		titled[name] = true
		if f, ok := g.form(name, decl, title, summary); ok {
			out = append(out, f)
		}
	}
	g.checkStrayDirectives(docs)
	g.checkUnreachedTags(titled)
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
	return form{typeName: name, title: title, summary: summary, fields: g.fields(decl.file, st)}, true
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
func (g *generator) checkUnreachedTags(titled map[string]bool) {
	for _, name := range slices.Sorted(maps.Keys(g.pkg.types)) {
		st, ok := g.pkg.types[name].spec.Type.(*ast.StructType)
		if !ok || titled[name] {
			continue
		}
		for _, f := range st.Fields.List {
			if _, ok := structTag(f).Lookup("form"); ok {
				g.addf(f.Pos(), "form tag in %s, which is not a titled config. Title %s if it is the module's config, or remove the tag.", name, name)
			}
		}
	}
}

// fields maps the fields of a titled config, in declaration order.
func (g *generator) fields(file *ast.File, st *ast.StructType) []formField {
	var out []formField
	for _, f := range st.Fields.List {
		tag := structTag(f)
		opts, err := parseOptions(tag.Get("form"))
		if err != nil {
			g.addf(f.Pos(), "%v.", err)
			continue
		}
		if opts.skip {
			continue
		}
		if len(f.Names) == 0 {
			g.addf(f.Pos(), "embedded field %s has no form type."+errSkip, types.ExprString(f.Type))
			continue
		}
		for _, name := range f.Names {
			key := tomlKey(tag, name.Name)
			if !name.IsExported() || key == "-" {
				continue
			}
			ff, err := g.field(file, f, name.Name, key, opts)
			if err != nil {
				g.addf(name.Pos(), "field %s %v", name.Name, err)
				continue
			}
			out = append(out, ff)
		}
	}
	return out
}

func (g *generator) field(file *ast.File, f *ast.Field, name, key string, opts options) (formField, error) {
	typ, err := g.formType(file, f.Type)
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
func (g *generator) formType(file *ast.File, expr ast.Expr) (string, error) {
	switch t := expr.(type) {
	case *ast.Ident:
		return g.namedType(t.Name)
	case *ast.StarExpr:
		return g.pointerType(file, t.X)
	case *ast.SelectorExpr:
		if isTimeDuration(file, t) {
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

func (g *generator) namedType(name string) (string, error) {
	switch name {
	case "string":
		return typeText, nil
	case "bool":
		return typeCheckbox, nil
	case "int", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32", "uint64", "float32", "float64":
		return typeNumber, nil
	}
	decl, ok := g.pkg.types[name]
	if !ok {
		return "", fmt.Errorf("has type %s, which no form type holds."+errSkip, name)
	}
	if m := g.pkg.methods[name]; m["UnmarshalText"] || m["UnmarshalTOML"] {
		return "", fmt.Errorf("has type %s, which decodes itself, so no form type knows what it accepts."+errSkip, name)
	}
	typ, err := g.formType(decl.file, decl.spec.Type)
	if err != nil {
		return "", fmt.Errorf("has type %s, which no form type holds."+errSkip, name)
	}
	return typ, nil
}

func (g *generator) pointerType(file *ast.File, elem ast.Expr) (string, error) {
	if g.isStruct(elem) {
		return "", fmt.Errorf("is a *%s table whose presence turns a feature on, so filling one of its fields would switch the feature on."+errSkip, types.ExprString(elem))
	}
	typ, err := g.formType(file, elem)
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
func (g *generator) isStruct(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.StructType:
		return true
	case *ast.Ident:
		decl, ok := g.pkg.types[t.Name]
		return ok && g.isStruct(decl.spec.Type)
	}
	return false
}
