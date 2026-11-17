// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
)

var testTree = Tree{Dir: "modules", Header: "// test header\n", Regenerate: "Regenerate the forms."}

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
	pkgs, err := loadPackages(memFS(map[string]string{alphaPath: src}), testTree.Dir)
	if err != nil {
		t.Fatalf("loadPackages: %v", err)
	}
	if len(pkgs) != 1 {
		t.Fatalf("loaded %d packages, want 1", len(pkgs))
	}
	g := &generator{pkg: pkgs[0]}
	return g, g.forms()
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
		"a list of tables":              {decl: "[]Node", decls: node, want: "has type []Node, which no form type holds."},
		"a map of tables":               {decl: "map[string]Node", decls: node, want: "has type map[string]Node, which no form type holds."},
		"a map of lists":                {decl: "map[string][]string", want: "has type map[string][]string, which no form type holds."},
		"a map with number keys":        {decl: "map[int]string", want: "has type map[int]string, which no form type holds."},
		"a list of numbers":             {decl: "[]int", want: "has type []int, which no form type holds."},
		"an array":                      {decl: "[2]string", want: "has type [2]string, which no form type holds."},
		"an interface":                  {decl: "interface{}", want: "has type interface{}, which no form type holds."},
		"any":                           {decl: "any", want: "has type any, which no form type holds."},
		"a nested table":                {decl: "Node", decls: node, want: "has type Node, which no form type holds."},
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
		"an embedded struct": {
			src:  configSrc("\tBase\n", "type Base struct{ Name string }\n"),
			line: 9,
			want: "embedded field Base has no form type." + errSkip,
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
