// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package helmdocs

import (
	"bytes"
	"encoding/json"
	"html"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/yuin/goldmark"
)

func TestRewrite(t *testing.T) {
	docs := []Document{{Source: "README.md", Page: "index", Title: "Helm"}, {Source: "extensions/README.md", Page: "extensions", Title: "Extensions"}}
	input := "[extensions](extensions/README.md#settings)\n[asset](helmfile/state.schema.json)\n[manual][ref]\n\n[ref]: <extensions/README.md#settings> \"Title\"\n\n[web](https://example.com) [anchor](#local)\n`[literal](extensions/README.md)`\n\n```sh\n[example](extensions/README.md)\n```\n\n    [indented](extensions/README.md)\n"
	got, err := Rewrite([]byte(input), "README.md", docs)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"[extensions](/docs/deployment/helm/extensions#settings)", "[asset](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/helmfile/state.schema.json)", "[ref]: </docs/deployment/helm/extensions#settings> \"Title\"", "`[literal](extensions/README.md)`", "```sh\n[example](extensions/README.md)\n```", "    [indented](extensions/README.md)", "[web](https://example.com) [anchor](#local)"} {
		if !strings.Contains(string(got), want) {
			t.Errorf("missing %q in %s", want, got)
		}
	}
	if _, err := Rewrite([]byte("[escape](../../secret.md)"), "README.md", docs); err == nil {
		t.Fatal("accepted source escape")
	}
}

func TestRewriteCodeSpansAndLiteralProse(t *testing.T) {
	docs := []Document{{Source: "README.md", Page: "index", Title: "Helm"}}
	for _, literal := range []string{
		"``one ` [literal](README.md)``",
		"`one `` [literal](README.md)`",
		"`unmatched ",
		"\\[literal](README.md)",
		"[literal\\](README.md)",
		"[manual][ref]\n[ref]: README.md",
		"~~~language [literal](README.md)\ncode\n~~~\n",
	} {
		input := literal + " [real](README.md#heading)"
		got, err := Rewrite([]byte(input), "README.md", docs)
		if err != nil {
			t.Fatal(err)
		}
		want := literal + " [real](/docs/deployment/helm/index#heading)"
		if string(got) != want {
			t.Errorf("Rewrite(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestRewriteLiteralHTML(t *testing.T) {
	docs := []Document{{Source: "README.md", Page: "index", Title: "Helm"}}
	cases := []struct{ input, want string }{
		{
			// The closing </pre> and --> lines are closure segments outside the block's lines.
			input: "<pre>\n[example](../example.md)\n</pre>\n\n<!--\n[hidden](../example.md) -->\n\n[real](README.md#literal-html-example)\n",
			want:  "<pre>\n[example](../example.md)\n</pre>\n\n<!--\n[hidden](../example.md) -->\n\n[real](/docs/deployment/helm/index#literal-html-example)\n",
		},
		{
			input: "Text <span title=\"[literal](../example.md)\">[real](README.md)</span>.\n",
			want:  "Text <span title=\"[literal](../example.md)\">[real](/docs/deployment/helm/index)</span>.\n",
		},
	}
	for _, tt := range cases {
		got, err := Rewrite([]byte(tt.input), "README.md", docs)
		if err != nil {
			t.Fatalf("Rewrite(%q): %v", tt.input, err)
		}
		if string(got) != tt.want {
			t.Errorf("Rewrite(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
	if _, err := Rewrite([]byte("Text <span>[escape](../../secret.md)</span>."), "README.md", docs); err == nil {
		t.Fatal("accepted a source escape between inline HTML tags")
	}
}

// TestRewriteSyntaxBoundaries checks that only destinations the CommonMark parser accepts
// change, including ones on continuation lines and inside block quotes and lists, while
// titles and malformed link-shaped text keep their exact bytes.
func TestRewriteSyntaxBoundaries(t *testing.T) {
	docs := []Document{{Source: "README.md", Page: "index", Title: "Helm"}, {Source: "quick-start/local-k8s.md", Page: "quick-start/local-k8s", Title: "Local K8s"}}
	const local, asset = "/docs/deployment/helm/quick-start/local-k8s", "https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/diagram.png"
	cases := []struct{ input, want string }{
		{"[Local][local]\n\n[local]:\n  quick-start/local-k8s.md\n", "[Local][local]\n\n[local]:\n  " + local + "\n"},
		{"> [local]: quick-start/local-k8s.md\n>\n> [Local][local]\n", "> [local]: " + local + "\n>\n> [Local][local]\n"},
		{"> [local]:\n> <quick-start/local-k8s.md>\n> \"See [x](../../secret.md)\"\n>\n> [Local][local]\n", "> [local]:\n> <" + local + ">\n> \"See [x](../../secret.md)\"\n>\n> [Local][local]\n"},
		{"[local]: quick-start/local-k8s.md (See ../../secret.md)\n\n[Local][local]\n", "[local]: " + local + " (See ../../secret.md)\n\n[Local][local]\n"},
		{"- [Local][local]\n\n  [local]:\n  quick-start/local-k8s.md\n  'See [x](../../secret.md)'\n", "- [Local][local]\n\n  [local]:\n  " + local + "\n  'See [x](../../secret.md)'\n"},
		{"[a\\]b]: quick-start/local-k8s.md \"[x](../../secret.md)\"\n\n[Local][a\\]b]\n", "[a\\]b]: " + local + " \"[x](../../secret.md)\"\n\n[Local][a\\]b]\n"},
		{"[dup]: quick-start/local-k8s.md\n[dup]: diagram.png\n\n[Local][dup]\n", "[dup]: " + local + "\n[dup]: " + asset + "\n\n[Local][dup]\n"},
		{"[Local](quick-start/local-k8s.md \"See [literal](../../sample.yaml)\")\n", "[Local](" + local + " \"See [literal](../../sample.yaml)\")\n"},
		{"![Diagram](diagram.png 'See [x](../../secret.md)')\n", "![Diagram](" + asset + " 'See [x](../../secret.md)')\n"},
		{"> [Local](\n> quick-start/local-k8s.md\n> \"See [x](../../secret.md)\")\n", "> [Local](\n> " + local + "\n> \"See [x](../../secret.md)\")\n"},
		{"[Local](quick-start/local-k8s.md (See ../../secret.md))\n", "[Local](" + local + " (See ../../secret.md))\n"},
		{"[![Diagram](diagram.png)](quick-start/local-k8s.md)\n", "[![Diagram](" + asset + ")](" + local + ")\n"},
		{"- `[x](../../secret.md)` <span title=\"[x](../../secret.md)\">\\[x](../../secret.md)</span>\n", "- `[x](../../secret.md)` <span title=\"[x](../../secret.md)\">\\[x](../../secret.md)</span>\n"},
		{"[open](../../secret.md \"unterminated\n", "[open](../../secret.md \"unterminated\n"},
		{"[trailing]: ../../secret.md \"title\" text\n", "[trailing]: ../../secret.md \"title\" text\n"},
		{"[empty]() [angle](<>)\n", "[empty]() [angle](<>)\n"},
	}
	for _, tt := range cases {
		got, err := Rewrite([]byte(tt.input), "README.md", docs)
		if err != nil {
			t.Fatalf("Rewrite(%q): %v", tt.input, err)
		}
		if string(got) != tt.want {
			t.Errorf("Rewrite(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
	for _, input := range []string{
		"[escape](../../secret.md \"See [x](quick-start/local-k8s.md)\")\n",
		"> [escape]:\n> ../../secret.md\n> 'title'\n",
		"- item\n\n  [escape]: <../../secret.md>\n",
	} {
		if _, err := Rewrite([]byte(input), "README.md", docs); err == nil {
			t.Errorf("accepted unsafe destination in %q", input)
		}
	}
}

func TestRewriteEscapedDestinations(t *testing.T) {
	docs := []Document{{Source: "README.md", Page: "index", Title: "Helm"}}
	cases := []struct {
		input    string
		path     string
		query    string
		fragment string
	}{
		{input: `[asset](examples/file\)copy.yaml)`, path: "/dsx-ai-factory/remediation-orchestrator/blob/main/helm/examples/file)copy.yaml"},
		{input: `[asset](examples/file\(copy\).yaml)`, path: "/dsx-ai-factory/remediation-orchestrator/blob/main/helm/examples/file(copy).yaml"},
		{input: `[asset](examples/file&amp;copy.yaml?one=1&amp;two=2#part)`, path: "/dsx-ai-factory/remediation-orchestrator/blob/main/helm/examples/file&copy.yaml", query: "one=1&two=2", fragment: "part"},
		{input: `[asset](examples/file&amp;copy;.yaml)`, path: "/dsx-ai-factory/remediation-orchestrator/blob/main/helm/examples/file&copy;.yaml"},
		{input: `[manual](README&#46;md#heading)`, path: "/docs/deployment/helm/index", fragment: "heading"},
		{input: "[asset][file]\n\n[file]: examples/file\\(copy\\).yaml", path: "/dsx-ai-factory/remediation-orchestrator/blob/main/helm/examples/file(copy).yaml"},
		// Links leaving the Helm module resolve against the application repository.
		{input: `[guide](../docs/docs/guides/deploying-scripts.md?tab=cli#steps)`, path: "/docs/guides/deploying-scripts", query: "tab=cli", fragment: "steps"},
		{input: `[guides](../docs/docs/guides/index.md)`, path: "/docs/guides"},
		{input: `[start](../docs/docs/getting-started/index.mdx#install)`, path: "/docs/getting-started", fragment: "install"},
		{input: `[home](../docs/docs/index.md)`, path: "/docs/"},
		{input: `[readme](../README.md#prerequisites)`, path: "/dsx-ai-factory/remediation-orchestrator/blob/main/README.md", fragment: "prerequisites"},
	}
	for _, tt := range cases {
		got, err := Rewrite([]byte(tt.input), "README.md", docs)
		if err != nil {
			t.Fatalf("Rewrite(%q): %v", tt.input, err)
		}
		// Render the rewritten Markdown so delimiter and entity handling are checked too.
		var rendered bytes.Buffer
		if err = goldmark.Convert(got, &rendered); err != nil {
			t.Fatal(err)
		}
		links := regexp.MustCompile(`<a href="([^"]*)"`).FindAllStringSubmatch(rendered.String(), -1)
		if len(links) != 1 {
			t.Fatalf("Rewrite(%q) rendered %d links: %s", tt.input, len(links), rendered.String())
		}
		parsed, err := url.Parse(html.UnescapeString(links[0][1]))
		if err != nil {
			t.Fatal(err)
		}
		if parsed.Path != tt.path || parsed.RawQuery != tt.query || parsed.Fragment != tt.fragment {
			t.Errorf("Rewrite(%q) = %q: unexpected URL components %+v", tt.input, got, parsed)
		}
	}
	for _, raw := range []string{`&#46;&#46;/&#46;&#46;/secret.yaml`, `\.\./\.\./secret.yaml`, `%2e%2e/%2e%2e/secret.yaml`, `examples/file%5ccopy.yaml`, `examples/file%00.yaml`, `bad%5cname/../README.md`, `bad%00name/../README.md`} {
		if _, err := destination(raw, "README.md", docs); err == nil {
			t.Errorf("accepted unsafe decoded destination %q", raw)
		}
	}
	if _, err := destination("../../../%2e%2e/secret.yaml", "docs/quick-start/local-k8s.md", docs); err == nil {
		t.Error("accepted a nested source's escape from the application repository")
	}
}

func TestInventoryValidation(t *testing.T) {
	for _, input := range []string{`[]`, `[{"source":"README.md","page":"index","title":"Helm"}]`, `[{"source":"README.md","page":"index","title":"Helm","audience":"invalid"}]`, `[{"source":"../README.md","page":"index","title":"Helm","audience":"operator"}]`, `[{"source":"README.md","page":"../index","title":"Helm","audience":"operator"}]`, `[{"source":"README.md","page":"index","title":"Helm","audience":"operator"},{"source":"README.md","page":"other","title":"Duplicate","audience":"operator"}]`} {
		if _, err := Load([]byte(input)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
	for _, page := range []string{"", "Index", "a b", "a:b", "a\nb", "a{b}", "-index", "index-", "a--b", "/index", "quick-start/", "quick-start//local", "./index", "quick-start/../index", "../index", "..", "a\\b", "Quick-Start/local", "quick-start/local.md"} {
		input, err := json.Marshal([]Document{{Source: "README.md", Page: page, Title: "Helm", Audience: "operator"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Load(input); err == nil {
			t.Errorf("accepted page %q", page)
		}
	}
	docs, err := Load([]byte(`[{"source":"README.md","page":"index","title":"Helm","audience":"operator"},{"source":"charts/README.md","page":"application-chart-2","title":"Chart","audience":"developer"},{"source":"quick-start/local-k8s.md","page":"quick-start/local-k8s","title":"Local K8s","audience":"operator"}]`))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 3 {
		t.Fatalf("loaded %d documents, want 3", len(docs))
	}
}

func TestWriteDeterministic(t *testing.T) {
	root := t.TempDir()
	out := t.TempDir()
	docs := []Document{{Source: "README.md", Page: "index", Title: "Helm"}}
	source := []byte("# Helm\n\n<a id=\"legacy-anchor\"></a>\n\n| Key | Value |\n| --- | --- |\n| x | {literal} |\n")
	if err := os.WriteFile(filepath.Join(root, "README.md"), source, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := WritePages(root, out, docs); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(filepath.Join(out, "index.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(first, []byte("mdx:\n  format: md")) || !bytes.HasSuffix(first, source) {
		t.Fatalf("invalid CommonMark page: %s", first)
	}
	if err = WritePages(root, out, docs); err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(filepath.Join(out, "index.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("output is not deterministic")
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("got %d generated entries, want page and category", len(entries))
	}
}

func TestWriteNestedPages(t *testing.T) {
	root := t.TempDir()
	out := t.TempDir()
	docs := []Document{
		{Source: "README.md", Page: "index", Title: "Helm"},
		{Source: "docs/quick-start/local-k8s.md", Page: "quick-start/local-k8s", Title: "Local K8s"},
		{Source: "docs/quick-start/shared-k8s.md", Page: "quick-start/shared-k8s", Title: "Shared K8s"},
		{Source: "docs/configuration/environments.md", Page: "configuration/environments", Title: "Environments"},
		{Source: "docs/operations/images.md", Page: "operations/images", Title: "Images"},
		{Source: "docs/reference/tools.md", Page: "reference/tools", Title: "Tools"},
		{Source: "DESIGN.md", Page: "reference/design", Title: "Design"},
	}
	sources := map[string]string{
		"README.md":                          "# Helm\n\n[Local](docs/quick-start/local-k8s.md#steps)\n",
		"docs/quick-start/local-k8s.md":      "# Local\n\n[Overview](../../README.md#install-the-stack) [Shared](shared-k8s.md) [Cluster](../configuration/environments.md#select-the-cluster) [kind](../../kind/config.yaml) [Script](../../../docs/docs/guides/first-scripts-checklist.md#write) [Prerequisites](../../../README.md#prerequisites)\n",
		"docs/quick-start/shared-k8s.md":     "# Shared\n\n[Local](./local-k8s.md#steps)\n",
		"docs/configuration/environments.md": "# Environments\n\n[Matrix](../reference/tools.md#support-matrix) [Limits](../../DESIGN.md#known-limits)\n",
		"docs/operations/images.md":          "# Images\n\n[Build](../quick-start/local-k8s.md#build-the-nro-image)\n",
		"docs/reference/tools.md":            "# Tools\n\n[lock](../../bazel/tools.lock.json)\n",
		"DESIGN.md":                          "# Design\n\n[Toolchain](docs/operations/images.md#toolchain-and-architecture)\n",
	}
	for name, content := range sources {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := WritePages(root, out, docs); err != nil {
		t.Fatal(err)
	}
	read := func(name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(out, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	for name, wants := range map[string][]string{
		"index.md":                      {"slug: /deployment/helm/index\n", "[Local](/docs/deployment/helm/quick-start/local-k8s#steps)"},
		"quick-start/local-k8s.md":      {"title: \"Local K8s\"\n", "slug: /deployment/helm/quick-start/local-k8s\n", "sidebar_position: 2\n", "mdx:\n  format: md", "[Overview](/docs/deployment/helm/index#install-the-stack)", "[Shared](/docs/deployment/helm/quick-start/shared-k8s)", "[Cluster](/docs/deployment/helm/configuration/environments#select-the-cluster)", "[kind](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/kind/config.yaml)", "[Script](/docs/guides/first-scripts-checklist#write)", "[Prerequisites](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/README.md#prerequisites)"},
		"quick-start/shared-k8s.md":     {"slug: /deployment/helm/quick-start/shared-k8s\n", "sidebar_position: 3\n", "[Local](/docs/deployment/helm/quick-start/local-k8s#steps)"},
		"configuration/environments.md": {"slug: /deployment/helm/configuration/environments\n", "sidebar_position: 4\n", "[Matrix](/docs/deployment/helm/reference/tools#support-matrix)", "[Limits](/docs/deployment/helm/reference/design#known-limits)"},
		"operations/images.md":          {"slug: /deployment/helm/operations/images\n", "[Build](/docs/deployment/helm/quick-start/local-k8s#build-the-nro-image)"},
		"reference/tools.md":            {"slug: /deployment/helm/reference/tools\n", "[lock](https://github.com/dsx-ai-factory/remediation-orchestrator/blob/main/helm/bazel/tools.lock.json)"},
		"reference/design.md":           {"slug: /deployment/helm/reference/design\n", "sidebar_position: 7\n", "[Toolchain](/docs/deployment/helm/operations/images#toolchain-and-architecture)"},
	} {
		page := read(name)
		// Helm pages are independent tasks, so none links to an inventory neighbor.
		wants = append(wants, "pagination_prev: null\n", "pagination_next: null\n")
		for _, want := range wants {
			if !strings.Contains(page, want) {
				t.Errorf("%s lacks %q:\n%s", name, want, page)
			}
		}
	}
	type category struct {
		Label    string `json:"label"`
		Position int    `json:"position"`
	}
	// Each category sits at the inventory position of its first page.
	for dir, want := range map[string]category{
		"quick-start":   {Label: "Quick Start", Position: 2},
		"configuration": {Label: "Configuration", Position: 4},
		"operations":    {Label: "Operations", Position: 5},
		"reference":     {Label: "Reference", Position: 6},
	} {
		var got category
		if err := json.Unmarshal([]byte(read(dir+"/_category_.json")), &got); err != nil {
			t.Fatalf("%s category: %v", dir, err)
		}
		if got != want {
			t.Errorf("%s category = %+v, want %+v", dir, got, want)
		}
	}
	var helm struct {
		Label string `json:"label"`
		Link  struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		} `json:"link"`
	}
	if err := json.Unmarshal([]byte(read("_category_.json")), &helm); err != nil {
		t.Fatal(err)
	}
	if helm.Label != "Helm" || helm.Link.Type != "doc" || helm.Link.ID != "deployment/helm/index" {
		t.Errorf("Helm category lost its index link: %+v", helm)
	}
	// Regenerating the same inventory writes the same root and category metadata.
	metadata := []string{"_category_.json", "quick-start/_category_.json", "configuration/_category_.json", "operations/_category_.json", "reference/_category_.json"}
	first := map[string]string{}
	for _, name := range metadata {
		first[name] = read(name)
	}
	if err := WritePages(root, out, docs); err != nil {
		t.Fatal(err)
	}
	for _, name := range metadata {
		if got := read(name); got != first[name] {
			t.Errorf("%s changed on regeneration: %q, then %q", name, first[name], got)
		}
	}
}
