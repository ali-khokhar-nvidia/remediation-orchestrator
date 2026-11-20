// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"errors"
	"fmt"
	"go/ast"
	"reflect"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The FormField types a generated field can take (modules/form.go).
const (
	typeText        = "text"
	typeDuration    = "duration"
	typeNumber      = "number"
	typeCheckbox    = "checkbox"
	typeTristate    = "tristate"
	typeTextList    = "text_list"
	typeKeyValueMap = "key_value_map"
)

// errSkip ends the messages whose fix is leaving the field out of the form.
const errSkip = ` Mark it form:"-" to leave it out of the form.`

type form struct {
	typeName string
	title    string
	summary  string
	fields   []formField // the config's own fields, and those of the structs it embeds
	groups   []formGroup // one per nested struct, after the fields
}

// formGroup holds the fields of a nested struct under the field's label.
type formGroup struct {
	label  string
	fields []formField
}

type formField struct {
	path        string
	label       string
	typ         string
	placeholder string
	help        string
	required    bool
}

// options are the settings of a field's form tag.
type options struct {
	skip     bool
	required bool
	secret   bool
	duration bool
	label    string
}

// fieldOnly reports whether o holds an option that applies to one input, so
// a group or an embedded struct cannot take it.
func (o options) fieldOnly() bool {
	return o.required || o.secret || o.duration
}

func parseOptions(tag string) (options, error) {
	var o options
	if tag == "" {
		return o, nil
	}
	if tag == "-" {
		o.skip = true
		return o, nil
	}
	for _, opt := range strings.Split(tag, ",") {
		switch {
		case opt == "required":
			o.required = true
		case opt == "secret":
			o.secret = true
		case opt == "duration":
			o.duration = true
		case opt == "-":
			return o, errors.New(`form:"-" leaves the field out, so it takes no other option`)
		case strings.HasPrefix(opt, "label="):
			if o.label = strings.TrimPrefix(opt, "label="); o.label == "" {
				return o, errors.New(`form:"label=" needs the label text`)
			}
		default:
			return o, fmt.Errorf("unknown form option %q. The options are -, required, secret, duration and label=<text>", opt)
		}
	}
	return o, nil
}

func isTimeDuration(file *ast.File, sel *ast.SelectorExpr) bool {
	id, ok := sel.X.(*ast.Ident)
	if !ok || sel.Sel.Name != "Duration" {
		return false
	}
	for _, imp := range file.Imports {
		if imp.Path.Value != `"time"` {
			continue
		}
		local := "time"
		if imp.Name != nil {
			local = imp.Name.Name
		}
		return local == id.Name
	}
	return false
}

func isIdent(expr ast.Expr, name string) bool {
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == name
}

func structTag(f *ast.Field) reflect.StructTag {
	if f.Tag == nil {
		return ""
	}
	tag, err := strconv.Unquote(f.Tag.Value)
	if err != nil {
		return ""
	}
	return reflect.StructTag(tag)
}

// tomlKey returns the key BurntSushi/toml decodes a field from: the tag's
// name, or the Go name when the tag gives none.
func tomlKey(tag reflect.StructTag, goName string) string {
	if name, _, _ := strings.Cut(tag.Get("toml"), ","); name != "" {
		return name
	}
	return goName
}

// helpText reads a field's doc comment, whose first word must be the field's
// Go name. The name goes, along with an "is" or "are" after it. A field with
// no doc comment uses its line comment as written.
func helpText(f *ast.Field, name string) (string, error) {
	if doc := commentText(f.Doc); doc != "" {
		first, rest := cutSpace(doc)
		if first != name {
			return "", fmt.Errorf("has a doc comment whose first word is %q, not %s. The form shows the rest of that comment as help text, so start it with %s and a space.", first, name, name)
		}
		rest = strings.TrimSpace(rest)
		if verb, after := cutSpace(rest); verb == "is" || verb == "are" {
			rest = strings.TrimSpace(after)
		}
		if rest != "" {
			r, size := utf8.DecodeRuneInString(rest)
			return string(unicode.ToUpper(r)) + rest[size:], nil
		}
	} else if line := commentText(f.Comment); line != "" {
		return line, nil
	}
	return "", errors.New("needs a doc comment that starts with its name and says what to enter, since the form shows it as help text." + errSkip)
}

// commentText joins a comment's lines, leaving out directives and lines with
// an oss-allow waiver, which covers that one line only.
func commentText(cg *ast.CommentGroup) string {
	if cg == nil {
		return ""
	}
	var lines []string
	for _, line := range strings.Split(cg.Text(), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.Contains(line, "oss-allow:") {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, " ")
}

// cutSpace splits s at its first white space, since a comment can separate
// words with a tab as well as a space.
func cutSpace(s string) (before, after string) {
	if i := strings.IndexFunc(s, unicode.IsSpace); i >= 0 {
		return s[:i], s[i:]
	}
	return s, ""
}

// initialisms spells the pieces of Go names that operators read as capitals.
var initialisms = map[string]string{"Arn": "ARN", "Arns": "ARNs", "Id": "ID", "Ids": "IDs"}

// label splits a Go name into words where the case changes, keeping a run of
// capitals together, so MQTTClientID reads "MQTT Client ID". A lone s after
// the run is its plural, so ManagedClusterIDs reads "Managed Cluster IDs".
func label(name string) string {
	runes := []rune(name)
	var words []string
	start := 0
	for i := 1; i < len(runes); i++ {
		nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1]) && !pluralS(runes, i+1)
		if unicode.IsUpper(runes[i]) && (!unicode.IsUpper(runes[i-1]) || nextLower) {
			words = append(words, string(runes[start:i]))
			start = i
		}
	}
	words = append(words, string(runes[start:]))
	for i, w := range words {
		if s, ok := initialisms[w]; ok {
			words[i] = s
		}
	}
	return strings.Join(words, " ")
}

// pluralS reports whether runes[i] is an s that ends a word.
func pluralS(runes []rune, i int) bool {
	return runes[i] == 's' && (i+1 == len(runes) || unicode.IsUpper(runes[i+1]))
}

// secretHint is the placeholder of a secret field, the reference shape that
// keeps the value out of the stored config. It names the package, which is
// the module's name for every module with a form, and the field's dotted path
// with underscores, since an environment variable name holds no dot.
func secretHint(pkgName, path string) string {
	return "e.g. {env:" + strings.ToUpper(pkgName+"_"+strings.ReplaceAll(path, ".", "_")) + "}"
}
