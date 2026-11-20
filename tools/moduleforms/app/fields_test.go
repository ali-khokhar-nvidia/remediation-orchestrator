// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
)

var testTree = Tree{Dir: "modules", ImportPath: "example.com/modules", Header: "// test header\n", Regenerate: "Regenerate the forms."}

const alphaPath = "modules/alpha/config.go"

// configSrc returns a config.go for package alpha whose titled ModuleConfig
// holds fields, followed by decls.
func configSrc(fields, decls string) string {
	return "package alpha\n\nimport \"time\"\n\n" +
		"// ModuleConfig configures alpha.\n//\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n" +
		fields + "}\n\n" + decls
}

// valueField returns a field named Value with a doc comment, typed and
// tagged by decl.
func valueField(decl string) string {
	return "\t// Value is a setting.\n\tValue " + decl + "\n"
}

func memFS(files map[string]string) fstest.MapFS {
	fsys := fstest.MapFS{testTree.Dir: &fstest.MapFile{Mode: fs.ModeDir}}
	for p, src := range files {
		fsys[p] = &fstest.MapFile{Data: []byte(src)}
	}
	return fsys
}

// alphaGenerator returns the generator of package alpha, whose config.go is
// src, after it built the package's forms.
func alphaGenerator(t *testing.T, src string) (*generator, []form) {
	t.Helper()
	return treeGenerator(t, map[string]string{alphaPath: src}, "modules/alpha")
}

// treeGenerator builds the forms of every package in files and returns the
// generator and forms of the package in dir.
func treeGenerator(t *testing.T, files map[string]string, dir string) (*generator, []form) {
	t.Helper()
	gens, forms := buildTree(t, files)
	for i, g := range gens {
		if g.pkg.dir == dir {
			return g, forms[i]
		}
	}
	t.Fatalf("no package in %s", dir)
	return nil, nil
}

// buildTree builds the forms of every package in files.
func buildTree(t *testing.T, files map[string]string) ([]*generator, [][]form) {
	t.Helper()
	pkgs, err := loadPackages(memFS(files), testTree.Dir)
	if err != nil {
		t.Fatalf("loadPackages: %v", err)
	}
	return buildForms(pkgs, testTree)
}

// alphaForm returns the one form of package alpha and fails on any finding.
func alphaForm(t *testing.T, src string) form {
	t.Helper()
	g, forms := alphaGenerator(t, src)
	if len(g.findings) > 0 {
		t.Fatalf("findings: %v", g.findings)
	}
	if len(forms) != 1 {
		t.Fatalf("got %d forms, want 1", len(forms))
	}
	return forms[0]
}

// alphaFormInTree returns the one form of package alpha among files and
// fails on a finding in any package, since the package that declares a
// struct is the one that reports its unreached tags.
func alphaFormInTree(t *testing.T, files map[string]string) form {
	t.Helper()
	gens, forms := buildTree(t, files)
	var alpha []form
	for i, g := range gens {
		if len(g.findings) > 0 {
			t.Fatalf("%s findings: %v", g.pkg.dir, g.findings)
		}
		if g.pkg.dir == "modules/alpha" {
			alpha = forms[i]
		}
	}
	if len(alpha) != 1 {
		t.Fatalf("got %d forms in modules/alpha, want 1", len(alpha))
	}
	return alpha[0]
}

// alphaOnlyFinding returns package alpha's one finding.
func alphaOnlyFinding(t *testing.T, src string) finding {
	t.Helper()
	g, _ := alphaGenerator(t, src)
	if len(g.findings) != 1 {
		t.Fatalf("got findings %v, want exactly one", g.findings)
	}
	return g.findings[0]
}

// alphaFinding returns the message of package alpha's one finding.
func alphaFinding(t *testing.T, src string) string {
	t.Helper()
	f := alphaOnlyFinding(t, src)
	if !strings.HasPrefix(f.pos, alphaPath+":") {
		t.Fatalf("finding at %q, want a line of %s", f.pos, alphaPath)
	}
	return f.message
}

func TestGenerateMapsEachFieldType(t *testing.T) {
	for name, tc := range map[string]struct {
		decl, decls string
		want        string
	}{
		"a string is text":                          {decl: "string", want: typeText},
		"a string marked duration is a duration":    {decl: "string `form:\"duration\"`", want: typeDuration},
		"a time.Duration is a duration":             {decl: "time.Duration", want: typeDuration},
		"a bool is a checkbox":                      {decl: "bool", want: typeCheckbox},
		"a *bool is a tristate":                     {decl: "*bool", want: typeTristate},
		"an int is a number":                        {decl: "int", want: typeNumber},
		"a uint64 is a number":                      {decl: "uint64", want: typeNumber},
		"a float64 is a number":                     {decl: "float64", want: typeNumber},
		"a *int is a number":                        {decl: "*int", want: typeNumber},
		"a []string is a text list":                 {decl: "[]string", want: typeTextList},
		"a map[string]string is a key value map":    {decl: "map[string]string", want: typeKeyValueMap},
		"a named string maps by its underlying":     {decl: "Mode", decls: "type Mode string\n", want: typeText},
		"a named duration string can be a duration": {decl: "Interval `form:\"duration\"`", decls: "type Interval string\n", want: typeDuration},
		"an alias maps by its target":               {decl: "Count", decls: "type Count = int\n", want: typeNumber},
		"a pointer to a named bool is a tristate":   {decl: "*Flag", decls: "type Flag bool\n", want: typeTristate},
	} {
		t.Run(name, func(t *testing.T) {
			f := alphaForm(t, configSrc(valueField(tc.decl), tc.decls))
			if len(f.fields) != 1 || f.fields[0].typ != tc.want {
				t.Fatalf("fields = %+v, want one %s field", f.fields, tc.want)
			}
		})
	}
}

func TestGenerateReadsDurationThroughARenamedTimeImport(t *testing.T) {
	src := "package alpha\n\nimport clock \"time\"\n\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n" + valueField("clock.Duration") + "}\n"
	if f := alphaForm(t, src); f.fields[0].typ != typeDuration {
		t.Fatalf("type = %q, want %q", f.fields[0].typ, typeDuration)
	}
}

func TestGenerateReadsDurationOnlyFromTheTimePackage(t *testing.T) {
	src := "package alpha\n\nimport units \"example.com/units\"\n\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n" + valueField("units.Duration") + "}\n"
	if got, want := alphaFinding(t, src), "field Value has type units.Duration, which no form type holds."+errSkip; got != want {
		t.Fatalf("finding = %q, want %q", got, want)
	}
}

func TestGenerateTakesThePathFromTheTOMLKey(t *testing.T) {
	f := alphaForm(t, configSrc(
		"\t// Host is the host.\n\tHost string `toml:\"host_name,omitempty\"`\n"+
			"\t// Port is the port.\n\tPort int `toml:\",omitempty\"`\n"+
			"\t// Zone is the zone.\n\tZone string\n", ""))
	var paths []string
	for _, ff := range f.fields {
		paths = append(paths, ff.path)
	}
	if got := strings.Join(paths, " "); got != "host_name Port Zone" {
		t.Fatalf("paths = %q, want the tag name, then the Go name for an empty or missing tag name", got)
	}
}

func TestGenerateRefusesAFieldNoFormTypeHolds(t *testing.T) {
	const node = "type Node struct{ Name string }\n"
	for name, tc := range map[string]struct {
		decl, decls string
		want        string
	}{
		"a list of tables":       {decl: "[]Node", decls: node, want: "has type []Node, which no form type holds."},
		"a map of tables":        {decl: "map[string]Node", decls: node, want: "has type map[string]Node, which no form type holds."},
		"a map of lists":         {decl: "map[string][]string", want: "has type map[string][]string, which no form type holds."},
		"a map with number keys": {decl: "map[int]string", want: "has type map[int]string, which no form type holds."},
		"a list of numbers":      {decl: "[]int", want: "has type []int, which no form type holds."},
		"an array":               {decl: "[2]string", want: "has type [2]string, which no form type holds."},
		"an interface":           {decl: "interface{}", want: "has type interface{}, which no form type holds."},
		"any":                    {decl: "any", want: "has type any, which no form type holds."},
		"a struct that decodes TOML": {
			decl: "Level", decls: "type Level struct{ Name string }\n\nfunc (l *Level) UnmarshalTOML(any) error { return nil }\n",
			want: "has type Level, which decodes itself, so no form type knows what it accepts.",
		},
		"a type of another package":     {decl: "uuid.UUID", want: "has type uuid.UUID, which no form type holds."},
		"a time that is not a duration": {decl: "time.Time", want: "has type time.Time, which no form type holds."},
		"a pointer to a string":         {decl: "*string", want: "has type *string, which no form type holds."},
		"a type that decodes text": {
			decl: "Level", decls: "type Level string\n\nfunc (l *Level) UnmarshalText([]byte) error { return nil }\n",
			want: "has type Level, which decodes itself, so no form type knows what it accepts.",
		},
		"a type that decodes TOML": {
			decl: "Level", decls: "type Level string\n\nfunc (l *Level) UnmarshalTOML(any) error { return nil }\n",
			want: "has type Level, which decodes itself, so no form type knows what it accepts.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := alphaFinding(t, configSrc(valueField(tc.decl), tc.decls))
			if want := "field Value " + tc.want + errSkip; got != want {
				t.Fatalf("finding = %q, want %q", got, want)
			}
		})
	}
}

func TestGenerateRefusesAPresenceTable(t *testing.T) {
	for name, tc := range map[string]struct{ decl, decls, want string }{
		"a pointer to a named struct": {decl: "*Tunnel", decls: "type Tunnel struct{ Host string }\n", want: "*Tunnel"},
		"a pointer to a struct type":  {decl: "*struct{ Host string }", want: "*struct{Host string}"},
	} {
		t.Run(name, func(t *testing.T) {
			got := alphaFinding(t, configSrc(valueField(tc.decl), tc.decls))
			want := "field Value is a " + tc.want + " table whose presence turns a feature on, so filling one of its fields would switch the feature on." + errSkip
			if got != want {
				t.Fatalf("finding = %q, want %q", got, want)
			}
		})
	}
}

func TestGenerateLeavesOutWhatTheFormCannotSet(t *testing.T) {
	f := alphaForm(t, configSrc(
		"\t// Host is the host.\n\tHost string\n"+
			"\tSkipped []Node `form:\"-\"`\n"+
			"\thidden []Node\n"+
			"\tIgnored []Node `toml:\"-\"`\n"+
			"\tBase `form:\"-\"`\n",
		"type Node struct{ Name string }\n\ntype Base struct{ Name string }\n"))
	if len(f.fields) != 1 || f.fields[0].path != "Host" {
		t.Fatalf("fields = %+v, want only Host", f.fields)
	}
}

func TestGenerateRejectsBrokenRules(t *testing.T) {
	const stray = "is not in a type's doc comment, so nothing reads it. Put it directly above the type's name, with no blank line between and inside the parentheses of a grouped declaration."
	const misspelled = "a directive is written //moduleforms:<key>, with no space after // and in lower case, so nothing reads this one."
	// A configSrc field's doc is on line 9 and the field on line 10.
	for name, tc := range map[string]struct {
		src  string
		line int
		want string
	}{
		"an unknown form option": {
			src:  configSrc(valueField("string `form:\"requried\"`"), ""),
			line: 10,
			want: `unknown form option "requried". The options are -, required, secret, duration and label=<text>.`,
		},
		"a dash with another option": {
			src:  configSrc(valueField("string `form:\"-,required\"`"), ""),
			line: 10,
			want: `form:"-" leaves the field out, so it takes no other option.`,
		},
		"a label option with no text": {
			src:  configSrc(valueField("string `form:\"label=\"`"), ""),
			line: 10,
			want: `form:"label=" needs the label text.`,
		},
		"duration on a number": {
			src:  configSrc(valueField("int `form:\"duration\"`"), ""),
			line: 10,
			want: `field Value is not a string, and form:"duration" marks a string that holds a Go duration. Remove duration from the tag.`,
		},
		"duration on a time.Duration": {
			src:  configSrc(valueField("time.Duration `form:\"duration\"`"), ""),
			line: 10,
			want: `field Value is not a string, and form:"duration" marks a string that holds a Go duration. Remove duration from the tag.`,
		},
		"secret on a number": {
			src:  configSrc(valueField("int `form:\"secret\"`"), ""),
			line: 10,
			want: `field Value is a number field, and form:"secret" marks a text field that holds a credential. Remove secret from the tag.`,
		},
		"secret on a duration": {
			src:  configSrc(valueField("string `form:\"duration,secret\"`"), ""),
			line: 10,
			want: `field Value is a duration field, and form:"secret" marks a text field that holds a credential. Remove secret from the tag.`,
		},
		"an embedded type that is not a struct": {
			src:  configSrc("\tBase\n", "type Base string\n"),
			line: 9,
			want: "embedded field Base has no form type." + errSkip,
		},
		"an embedded struct from outside the tree": {
			src:  "package alpha\n\nimport \"example.com/other\"\n\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n\tother.Base\n}\n",
			line: 7,
			want: "embedded field other.Base has no form type." + errSkip,
		},
		"an embedded struct with a toml key": {
			src:  configSrc("\tBase `toml:\"base\"`\n", "type Base struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 9,
			want: `embedded field Base has the toml key "base", so it decodes as a nested table. Give the field a name.` + errSkip,
		},
		"an embedded struct with form options": {
			src:  configSrc("\tBase `form:\"required\"`\n", "type Base struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 9,
			want: "embedded field Base has form options, but its fields join the form one by one. Tag those fields instead.",
		},
		"an embedded struct with a label": {
			src:  configSrc("\tBase `form:\"label=Base\"`\n", "type Base struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 9,
			want: "embedded field Base has form options, but its fields join the form one by one. Tag those fields instead.",
		},
		"a group marked required": {
			src:  configSrc("\t// Tunnel holds a table.\n\tTunnel Tunnel `toml:\"tunnel\" form:\"required\"`\n", "type Tunnel struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 10,
			want: "field Tunnel is a group, which takes only a label. Put required, secret and duration on the group's fields.",
		},
		"a group marked secret": {
			src:  configSrc("\t// Tunnel holds a table.\n\tTunnel Tunnel `toml:\"tunnel\" form:\"secret\"`\n", "type Tunnel struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 10,
			want: "field Tunnel is a group, which takes only a label. Put required, secret and duration on the group's fields.",
		},
		"a group marked duration": {
			src:  configSrc("\t// Tunnel holds a table.\n\tTunnel Tunnel `toml:\"tunnel\" form:\"duration\"`\n", "type Tunnel struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 10,
			want: "field Tunnel is a group, which takes only a label. Put required, secret and duration on the group's fields.",
		},
		"a nested struct inside a nested struct": {
			src: configSrc("\t// Outer holds a table.\n\tOuter Outer `toml:\"outer\"`\n",
				"type Outer struct {\n\t// Inner is a table.\n\tInner Inner `toml:\"inner\"`\n}\n\ntype Inner struct {\n\t// Name is the name.\n\tName string\n}\n"),
			line: 15,
			want: "field Inner is a table inside the table outer, and a form group cannot hold another group." + errSkip,
		},
		"an unknown directive": {
			src:  "package alpha\n\n//moduleforms:title Alpha\n//moduleforms:group Network\ntype ModuleConfig struct{}\n",
			line: 4,
			want: "unknown directive //moduleforms:group. moduleforms reads title and summary.",
		},
		"a directive with no text": {
			src:  "package alpha\n\n//moduleforms:title Alpha\n//moduleforms:summary\ntype ModuleConfig struct{}\n",
			line: 4,
			want: "//moduleforms:summary needs text after it.",
		},
		"an empty title beside a summary": {
			src:  "package alpha\n\n//moduleforms:title\n//moduleforms:summary Runs alpha jobs\ntype ModuleConfig struct{}\n",
			line: 3,
			want: "//moduleforms:title needs text after it.",
		},
		"a summary with no title": {
			src:  "package alpha\n\n// ModuleConfig configures alpha.\n//\n//moduleforms:summary Runs alpha jobs\ntype ModuleConfig struct{}\n",
			line: 5,
			want: "//moduleforms:summary needs a //moduleforms:title in the same doc comment.",
		},
		"a title twice": {
			src:  "package alpha\n\n//moduleforms:title Alpha\n//moduleforms:title Beta\ntype ModuleConfig struct{}\n",
			line: 4,
			want: "//moduleforms:title already appears in this doc comment. Keep one.",
		},
		"a summary twice": {
			src:  "package alpha\n\n//moduleforms:title Alpha\n//moduleforms:summary One\n//moduleforms:summary Two\ntype ModuleConfig struct{}\n",
			line: 5,
			want: "//moduleforms:summary already appears in this doc comment. Keep one.",
		},
		"a space after the slashes": {
			src:  "package alpha\n\n// moduleforms:title Alpha\ntype ModuleConfig struct{}\n",
			line: 3,
			want: misspelled,
		},
		"capitals in the prefix": {
			src:  "package alpha\n\n//ModuleForms:title Alpha\ntype ModuleConfig struct{}\n",
			line: 3,
			want: misspelled,
		},
		"a title on a type group": {
			src:  "package alpha\n\n// Configs.\n//\n//moduleforms:title Alpha\ntype (\n\tModuleConfig struct{}\n\tOther struct{}\n)\n",
			line: 5,
			want: "//moduleforms:title " + stray,
		},
		"a title split from its type by a blank line": {
			src:  "package alpha\n\n//moduleforms:title Alpha\n\ntype ModuleConfig struct{}\n",
			line: 3,
			want: "//moduleforms:title " + stray,
		},
		"a directive in a field's doc": {
			src:  configSrc("\t// Host is the host.\n\t//moduleforms:summary Runs alpha jobs\n\tHost string\n", ""),
			line: 10,
			want: "//moduleforms:summary " + stray,
		},
		"a title on an alias": {
			src:  "package alpha\n\nimport \"example.com/other\"\n\n//moduleforms:title Alpha\ntype ModuleConfig = other.Config\n",
			line: 6,
			want: "ModuleConfig is an alias, and a method can only be declared in its type's own package. Put the title on the aliased type.",
		},
		"a title beside a hand-written form": {
			src:  configSrc("", "func (*ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor { return modules.ModuleConfigDescriptor{} }\n"),
			line: 8,
			want: "ModuleConfig has a hand-written ConfigDescriptor method. Remove the title or the method.",
		},
		"a title on a single-tenant config": {
			src:  configSrc("", "func (ModuleConfig) SingleTenantOnly() bool { return true }\n"),
			line: 8,
			want: "ModuleConfig is single-tenant only, so onboarding never offers it. Remove the title.",
		},
		"a title on a type that is not a struct": {
			src:  "package alpha\n\n//moduleforms:title Alpha\ntype ModuleConfig map[string]string\n",
			line: 4,
			want: "ModuleConfig is not a struct, so it has no fields for a form.",
		},
		"a title on a table nested directly": {
			src:  "package alpha\n\ntype ModuleConfig struct {\n\tPolicy Policy\n}\n\n//moduleforms:title Policy\ntype Policy struct{}\n",
			line: 8,
			want: "Policy is a table inside ModuleConfig, and onboarding reads the form of the module's config only. Remove the title and keep this table in a hand-written form.",
		},
		"a title on a table nested through a slice of pointers": {
			src:  "package alpha\n\ntype ModuleConfig struct {\n\tPolicies []*Policy\n}\n\n//moduleforms:title Policy\ntype Policy struct{}\n",
			line: 8,
			want: "Policy is a table inside ModuleConfig, and onboarding reads the form of the module's config only. Remove the title and keep this table in a hand-written form.",
		},
		"a title on a table nested as a map value": {
			src:  "package alpha\n\ntype ModuleConfig struct {\n\tByName map[string]Policy\n}\n\n//moduleforms:title Policy\ntype Policy struct{}\n",
			line: 8,
			want: "Policy is a table inside ModuleConfig, and onboarding reads the form of the module's config only. Remove the title and keep this table in a hand-written form.",
		},
		"a title on a table embedded": {
			src:  "package alpha\n\ntype ModuleConfig struct {\n\tPolicy\n}\n\n//moduleforms:title Policy\ntype Policy struct{}\n",
			line: 8,
			want: "Policy is a table inside ModuleConfig, and onboarding reads the form of the module's config only. Remove the title and keep this table in a hand-written form.",
		},
		"a title on a table one of whose field names is exported": {
			src:  "package alpha\n\ntype ModuleConfig struct {\n\tlocal, Shared Policy\n}\n\n//moduleforms:title Policy\ntype Policy struct{}\n",
			line: 8,
			want: "Policy is a table inside ModuleConfig, and onboarding reads the form of the module's config only. Remove the title and keep this table in a hand-written form.",
		},
		"a form tag that no titled config reaches": {
			src:  configSrc("", "type Other struct {\n\tHost string `form:\"required\"`\n}\n"),
			line: 12,
			want: "form tag in Other, which is not a titled config. Title Other if it is the module's config, or remove the tag.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			want := fmt.Sprintf("%s:%d: %s", alphaPath, tc.line, tc.want)
			if got := alphaOnlyFinding(t, tc.src).String(); got != want {
				t.Fatalf("finding = %q, want %q", got, want)
			}
		})
	}
}

// A module's runtime struct keeps its config in an unexported field, which
// TOML never decodes, so the config is not a nested table.
func TestGenerateAcceptsAConfigHeldInAnUnexportedField(t *testing.T) {
	src := "package alpha\n\n//moduleforms:title Alpha\ntype ModuleConfig struct{}\n\ntype runtime struct {\n\tcfg, other *ModuleConfig\n}\n"
	if f := alphaForm(t, src); f.title != "Alpha" {
		t.Fatalf("title = %q, want Alpha", f.title)
	}
}

func TestGenerateReadsATitleOnATypeInAGroup(t *testing.T) {
	src := "package alpha\n\ntype (\n\t// ModuleConfig configures alpha.\n\t//\n\t//moduleforms:title Alpha\n\tModuleConfig struct{}\n)\n"
	if f := alphaForm(t, src); f.title != "Alpha" {
		t.Fatalf("title = %q, want Alpha from the spec's own doc", f.title)
	}
}

func TestGenerateTakesTheFormTextFromItsDirectives(t *testing.T) {
	src := "package alpha\n\n// ModuleConfig configures alpha.\n//\n//moduleforms:title  Alpha Service \n//moduleforms:summary\tRuns alpha jobs\ntype ModuleConfig struct{}\n"
	if f := alphaForm(t, src); f.title != "Alpha Service" || f.summary != "Runs alpha jobs" {
		t.Fatalf("title %q summary %q, want the trimmed directive text", f.title, f.summary)
	}
}

func TestHelpText(t *testing.T) {
	rewrite := func(first string) string {
		return fmt.Sprintf("field Host has a doc comment whose first word is %q, not Host. The form shows the rest of that comment as help text, so start it with Host and a space.", first)
	}
	const missing = "field Host needs a doc comment that starts with its name and says what to enter, since the form shows it as help text." + errSkip
	for name, tc := range map[string]struct{ field, want, finding string }{
		"the name and is go":              {field: "\t// Host is the server host.\n\tHost string\n", want: "The server host."},
		"the name and are go":             {field: "\t// Host are the server hosts.\n\tHost string\n", want: "The server hosts."},
		"a verb after the name stays":     {field: "\t// Host names the server.\n\tHost string\n", want: "Names the server."},
		"lines join with spaces":          {field: "\t// Host is the server\n\t// host name.\n\tHost string\n", want: "The server host name."},
		"extra spaces go":                 {field: "\t// Host  is  the server host.\n\tHost string\n", want: "The server host."},
		"a tab after the name":            {field: "\t// Host\tis the server host.\n\tHost string\n", want: "The server host."},
		"a tab after is":                  {field: "\t// Host is\tthe server host.\n\tHost string\n", want: "The server host."},
		"a waiver line is dropped":        {field: "\t// Host is the server host.\n\t// oss-allow: example only\n\tHost string\n", want: "The server host."},
		"a directive line is dropped":     {field: "\t// Host is the server host.\n\t//lint:ignore U1000 kept\n\tHost string\n", want: "The server host."},
		"a line comment stays as written": {field: "\tHost string // server host, such as db1\n", want: "server host, such as db1"},
		"a waiver-only doc uses the line comment": {
			field: "\t// oss-allow: example only\n\tHost string // server host\n", want: "server host",
		},
		"a doc that skips the name":               {field: "\t// The server host.\n\tHost string\n", finding: rewrite("The")},
		"a doc that starts with punctuation":      {field: "\t// - the server host.\n\tHost string\n", finding: rewrite("-")},
		"a doc that starts with a longer word":    {field: "\t// Hostname is the server.\n\tHost string\n", finding: rewrite("Hostname")},
		"a doc that continues with a digit":       {field: "\t// Host2 is the server.\n\tHost string\n", finding: rewrite("Host2")},
		"a doc that continues with an underscore": {field: "\t// Host_name is the server.\n\tHost string\n", finding: rewrite("Host_name")},
		"a doc that continues with punctuation":   {field: "\t// Host, when set, names the server.\n\tHost string\n", finding: rewrite("Host,")},
		"a doc that is only the name":             {field: "\t// Host\n\tHost string\n", finding: missing},
		"a doc that is only the name and is":      {field: "\t// Host is\n\tHost string\n", finding: missing},
		"no comment":                              {field: "\tHost string\n", finding: missing},
	} {
		t.Run(name, func(t *testing.T) {
			src := configSrc(tc.field, "")
			if tc.finding != "" {
				if got := alphaFinding(t, src); got != tc.finding {
					t.Fatalf("finding = %q, want %q", got, tc.finding)
				}
				return
			}
			if f := alphaForm(t, src); f.fields[0].help != tc.want {
				t.Fatalf("help = %q, want %q", f.fields[0].help, tc.want)
			}
		})
	}
}

func TestLabelSpellsInitialisms(t *testing.T) {
	for name, want := range map[string]string{
		"Region":            "Region",
		"BrokerURL":         "Broker URL",
		"MQTTClientID":      "MQTT Client ID",
		"SSATokenURL":       "SSA Token URL",
		"RootCAPath":        "Root CA Path",
		"AccessKeyId":       "Access Key ID",
		"RoleArn":           "Role ARN",
		"S3Bucket":          "S3 Bucket",
		"MaxRetries":        "Max Retries",
		"ManagedClusterIDs": "Managed Cluster IDs",
		"ScreentestURLs":    "Screentest URLs",
		"ClusterIds":        "Cluster IDs",
		"RoleArns":          "Role ARNs",
		"TLSSettings":       "TLS Settings",
	} {
		if got := label(name); got != want {
			t.Errorf("label(%q) = %q, want %q", name, got, want)
		}
	}
}

// ociBase is a shared struct in another package of the tree, as the OCI
// configs embed theirs. Its tags serve every config that embeds it.
const ociBase = `package oci

type Base struct {
	// User is the user ID.
	User string ` + "`toml:\"user\" form:\"required\"`" + `
	// Key is the signing key.
	Key string ` + "`toml:\"key\" form:\"secret\"`" + `
}
`

// ociConfigSrc returns a config.go for package alpha that imports the oci
// package of the tree and whose titled ModuleConfig holds fields.
func ociConfigSrc(fields string) string {
	return "package alpha\n\nimport \"example.com/modules/oci\"\n\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n" + fields + "}\n"
}

func TestGenerateFlattensEmbeddedStructsFromAnotherPackage(t *testing.T) {
	for name, embed := range map[string]struct{ imp, field string }{
		"by its package name":              {imp: `"example.com/modules/oci"`, field: "oci.Base"},
		"by a renamed import":              {imp: `shared "example.com/modules/oci"`, field: "shared.Base"},
		"after another import of the tree": {imp: "(\n\t\"example.com/modules/beta\"\n\t\"example.com/modules/oci\"\n)", field: "oci.Base"},
	} {
		t.Run(name, func(t *testing.T) {
			src := "package alpha\n\nimport " + embed.imp + "\n\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n" +
				"\t// Region is the region.\n\tRegion string `toml:\"region\"`\n\t" + embed.field + "\n" +
				"\t// Zone is the zone.\n\tZone string `toml:\"zone\"`\n}\n"
			g, forms := treeGenerator(t, map[string]string{alphaPath: src, "modules/oci/base.go": ociBase, "modules/beta/beta.go": "package beta\n"}, "modules/alpha")
			if len(g.findings) > 0 {
				t.Fatalf("findings: %v", g.findings)
			}
			want := []formField{
				{path: "region", label: "Region", typ: typeText, help: "The region."},
				{path: "user", label: "User", typ: typeText, help: "The user ID.", required: true},
				{path: "key", label: "Key", typ: typeText, help: "The signing key.", placeholder: "e.g. {env:ALPHA_KEY}"},
				{path: "zone", label: "Zone", typ: typeText, help: "The zone."},
			}
			if len(forms) != 1 || !slices.Equal(forms[0].fields, want) || len(forms[0].groups) != 0 {
				t.Fatalf("forms = %+v, want the embedded fields in place, named for alpha's module", forms)
			}
		})
	}
}

func TestGenerateKeepsTheDirectFieldOverAPromotedOne(t *testing.T) {
	for name, tc := range map[string]struct {
		direct string
		want   []formField
	}{
		"direct field on the form": {
			direct: "\t// User is the alpha user.\n\tUser string `toml:\"user\"`\n",
			want: []formField{
				{path: "key", label: "Key", typ: typeText, help: "The signing key.", placeholder: "e.g. {env:ALPHA_KEY}"},
				{path: "user", label: "User", typ: typeText, help: "The alpha user."},
			},
		},
		"direct field left off the form": {
			direct: "\t// User is the alpha user.\n\tUser string `toml:\"user\" form:\"-\"`\n",
			want: []formField{
				{path: "key", label: "Key", typ: typeText, help: "The signing key.", placeholder: "e.g. {env:ALPHA_KEY}"},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			src := "package alpha\n\nimport \"example.com/modules/oci\"\n\n//moduleforms:title Alpha\ntype ModuleConfig struct {\n\toci.Base\n" + tc.direct + "}\n"
			g, forms := treeGenerator(t, map[string]string{alphaPath: src, "modules/oci/base.go": ociBase}, "modules/alpha")
			if len(g.findings) > 0 {
				t.Fatalf("findings: %v", g.findings)
			}
			if len(forms) != 1 || !slices.Equal(forms[0].fields, tc.want) {
				t.Fatalf("forms = %+v, want %+v", forms, tc.want)
			}
		})
	}
}

// The tagged struct's package sorts before the config that reaches it, as
// oci does before oci/ocisr, so its tags count as reached only when the
// check waits for every package. Reaching Base must still leave the tags of
// an unused struct beside it reported.
func TestGenerateCountsTagsReachedFromALaterPackage(t *testing.T) {
	config := "package ocisr\n\nimport \"example.com/modules/oci\"\n\n//moduleforms:title OCI SR\ntype ModuleConfig struct {\n\toci.Base\n}\n"
	base := ociBase + "\ntype Unused struct {\n\tHost string `form:\"required\"`\n}\n"
	gens, _ := buildTree(t, map[string]string{"modules/oci/base.go": base, "modules/oci/ocisr/config.go": config})
	var got []string
	for _, g := range gens {
		for _, f := range g.findings {
			got = append(got, f.String())
		}
	}
	want := []string{"modules/oci/base.go:11: form tag in Unused, which is not a titled config. Title Unused if it is the module's config, or remove the tag."}
	if !slices.Equal(got, want) {
		t.Fatalf("findings = %q, want %q and none for Base", got, want)
	}
}

func TestGenerateFlattensALocalEmbeddedStruct(t *testing.T) {
	f := alphaForm(t, configSrc("\tBase\n", "type Base struct {\n\t// Name is the name.\n\tName string `toml:\"name\" form:\"required\"`\n}\n"))
	if len(f.fields) != 1 || f.fields[0].path != "name" || !f.fields[0].required {
		t.Fatalf("fields = %+v, want Base's name in place", f.fields)
	}
}

// An embedded struct whose every field is left out adds no control and no
// group, and the config's own fields keep their places around it.
func TestGenerateAddsNothingForAnEmbeddedStructWithEveryFieldLeftOut(t *testing.T) {
	const decls = "type Base struct {\n\tRules []string `toml:\"rules\" form:\"-\"`\n\tTunnel Tunnel `toml:\"tunnel\" form:\"-\"`\n\tProxy Proxy `toml:\"proxy\"`\n}\n\n" +
		"type Tunnel struct {\n\t// Address is the tunnel address.\n\tAddress string `toml:\"address\"`\n}\n\n" +
		"type Proxy struct {\n\tURL string `toml:\"url\" form:\"-\"`\n}\n"
	const host, zone = "\t// Host is the host.\n\tHost string `toml:\"host\"`\n", "\t// Zone is the zone.\n\tZone string `toml:\"zone\"`\n"
	for name, files := range map[string]map[string]string{
		"a local embedded struct": {alphaPath: configSrc(host+"\tBase\n"+zone, decls)},
		"an embedded struct from another package": {
			alphaPath:             ociConfigSrc(host + "\toci.Base\n" + zone),
			"modules/oci/base.go": "package oci\n\n" + decls,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := alphaFormInTree(t, files)
			want := []formField{
				{path: "host", label: "Host", typ: typeText, help: "The host."},
				{path: "zone", label: "Zone", typ: typeText, help: "The zone."},
			}
			if !slices.Equal(f.fields, want) || len(f.groups) != 0 {
				t.Fatalf("fields = %+v, groups = %+v, want %+v and no group", f.fields, f.groups, want)
			}
		})
	}
}

func TestGenerateReportsABrokenSharedStructOnce(t *testing.T) {
	config := func(pkgName string) string {
		return "package " + pkgName + "\n\nimport \"example.com/modules/oci\"\n\n//moduleforms:title " + pkgName + "\ntype ModuleConfig struct {\n\toci.Base\n}\n"
	}
	_, findings, err := generate(memFS(map[string]string{
		"modules/alpha/config.go": config("alpha"),
		"modules/beta/config.go":  config("beta"),
		"modules/oci/base.go":     "package oci\n\ntype Base struct {\n\t// General\n\tUser string\n}\n",
	}), testTree)
	if err != nil {
		t.Fatal(err)
	}
	want := `modules/oci/base.go:5: field User has a doc comment whose first word is "General", not User. The form shows the rest of that comment as help text, so start it with User and a space.`
	if len(findings) != 1 || findings[0].String() != want {
		t.Fatalf("findings = %v, want once: %s", findings, want)
	}
}

func TestGenerateGroupsNestedStructs(t *testing.T) {
	src := configSrc(
		"\t// Host is the host.\n\tHost string `toml:\"host\"`\n"+
			"\t// Tunnel is not shown, since a group has no help text.\n\tTunnel Tunnel `toml:\"tunnel\"`\n"+
			"\tProxy Proxy `toml:\"proxy\" form:\"label=HTTP Proxy\"`\n"+
			"\tHidden Hidden `toml:\"hidden\"`\n",
		"type Tunnel struct {\n\t// Address is the tunnel address.\n\tAddress string `toml:\"address\" form:\"required\"`\n"+
			"\t// Token is the tunnel token.\n\tToken string `toml:\"token\" form:\"secret\"`\n}\n\n"+
			"type Proxy struct {\n\tBase\n}\n\n"+
			"type Base struct {\n\t// URL is the proxy URL.\n\tURL string `toml:\"url\"`\n}\n\n"+
			"type Hidden struct {\n\tSecret []Tunnel `form:\"-\"`\n}\n")
	f := alphaForm(t, src)
	wantFields := []formField{{path: "host", label: "Host", typ: typeText, help: "The host."}}
	wantGroups := []formGroup{
		{label: "Tunnel", fields: []formField{
			{path: "tunnel.address", label: "Address", typ: typeText, help: "The tunnel address.", required: true},
			{path: "tunnel.token", label: "Token", typ: typeText, help: "The tunnel token.", placeholder: "e.g. {env:ALPHA_TUNNEL_TOKEN}"},
		}},
		{label: "HTTP Proxy", fields: []formField{{path: "proxy.url", label: "URL", typ: typeText, help: "The proxy URL."}}},
	}
	if !slices.Equal(f.fields, wantFields) {
		t.Fatalf("fields = %+v, want %+v", f.fields, wantFields)
	}
	if !slices.EqualFunc(f.groups, wantGroups, func(a, b formGroup) bool { return a.label == b.label && slices.Equal(a.fields, b.fields) }) {
		t.Fatalf("groups = %+v, want %+v and no group for a struct with nothing to show", f.groups, wantGroups)
	}
}

// A table nested in an embedded struct decodes under the config's own table,
// so it is a group of the config with paths under its key. When the embedded
// struct is in another package, its nested type resolves there.
func TestGenerateGroupsAStructNestedInAnEmbeddedOne(t *testing.T) {
	const decls = "type Base struct {\n\t// User is the user ID.\n\tUser string `toml:\"user\"`\n\tTunnel Tunnel `toml:\"tunnel\"`\n}\n\n" +
		"type Tunnel struct {\n\t// Address is the tunnel address.\n\tAddress string `toml:\"address\" form:\"required\"`\n" +
		"\t// Token is the tunnel token.\n\tToken string `toml:\"token\" form:\"secret\"`\n}\n"
	const host = "\t// Host is the host.\n\tHost string `toml:\"host\"`\n"
	for name, files := range map[string]map[string]string{
		"a local embedded struct": {alphaPath: configSrc(host+"\tBase\n", decls)},
		"an embedded struct from another package": {
			alphaPath:             ociConfigSrc(host + "\toci.Base\n"),
			"modules/oci/base.go": "package oci\n\n" + decls,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := alphaFormInTree(t, files)
			wantFields := []formField{
				{path: "host", label: "Host", typ: typeText, help: "The host."},
				{path: "user", label: "User", typ: typeText, help: "The user ID."},
			}
			wantGroups := []formGroup{{label: "Tunnel", fields: []formField{
				{path: "tunnel.address", label: "Address", typ: typeText, help: "The tunnel address.", required: true},
				{path: "tunnel.token", label: "Token", typ: typeText, help: "The tunnel token.", placeholder: "e.g. {env:ALPHA_TUNNEL_TOKEN}"},
			}}}
			if !slices.Equal(f.fields, wantFields) {
				t.Fatalf("fields = %+v, want %+v", f.fields, wantFields)
			}
			if !slices.EqualFunc(f.groups, wantGroups, func(a, b formGroup) bool { return a.label == b.label && slices.Equal(a.fields, b.fields) }) {
				t.Fatalf("groups = %+v, want %+v", f.groups, wantGroups)
			}
		})
	}
}
