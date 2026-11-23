// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsync

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/helmdocs"
)

func TestConvertPreservesCodeAndRewritesLinks(t *testing.T) {
	source := "---\ntitle: Guide\nsidebar_position: 2\n---\n\n{/* Copyright */}\n\n# Guide\n\n" +
		"[Start](/docs/getting-started#run) and `{secret:KEY}`.\n\n" +
		"[Reference](../reference/starlark).\n\n" +
		"::::warning Authentication\nUse <token> and {name}.\n::::\n\n" +
		"```sh\n# literal title\necho '{secret:KEY}' /docs/getting-started\n```\n"
	got, err := Convert([]byte(source), "guides/example.md", map[string]string{"getting-started": "getting-started/index.mdx", "reference/starlark": "reference/starlark/overview.mdx"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"{/* Copyright */}",
		"[Start](../getting-started/index.mdx#run)",
		"[Reference](../reference/starlark/overview.mdx)",
		"`{secret:KEY}`",
		`<Warning title="Authentication">`,
		"&lt;token&gt;", "\\{name\\}", "</Warning>",
		"```sh\n# literal title\necho '{secret:KEY}' /docs/getting-started\n```",
	} {
		if !strings.Contains(string(got), want) {
			t.Errorf("converted page lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(string(got), "sidebar_position") || strings.Contains(string(got), "# Guide") {
		t.Fatalf("Docusaurus metadata remains:\n%s", got)
	}
}

func TestConvertRewritesAPILinksToFernRESTAPI(t *testing.T) {
	source := "---\ntitle: Reference\n---\n\n" +
		"[Overview](/docs/reference/api/nvidia-remediation-orchestration-server-api).\n\n" +
		"[Root](/docs/reference/api).\n\n" +
		"[Relative](./api/add-new-script).\n"
	got, err := Convert([]byte(source), "reference/index.md", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"[Overview](/remediation-orchestrator/reference/rest-api)",
		"[Root](/remediation-orchestrator/reference/rest-api)",
		"[Relative](/remediation-orchestrator/reference/rest-api)",
	} {
		if !strings.Contains(string(got), want) {
			t.Errorf("converted page lacks %q:\n%s", want, got)
		}
	}
}

func TestConvertRejectsUnresolvedRoutes(t *testing.T) {
	_, err := Convert([]byte("---\ntitle: Guide\n---\n[Missing](/docs/no-such-page)"), "guide.md", nil)
	if err == nil || !strings.Contains(err.Error(), "no Fern page") {
		t.Fatalf("error = %v", err)
	}
}

func TestConvertPreservesLiteralCodeBlocks(t *testing.T) {
	for _, tt := range []struct {
		name, code string
	}{
		{name: "long backtick fence", code: "````md\n```\n# literal title\n:::warning\nliteral\n:::\n````\n"},
		{name: "long tilde fence", code: "~~~~md\n~~~\n# literal title\n:::warning\nliteral\n:::\n~~~~\n"},
		{name: "fence with suffix is not a closer", code: "```md\n```sh\n# literal title\n:::warning\nliteral\n:::\n```\n"},
		{name: "indented code", code: "    :::warning\n    # literal title\n    literal\n    :::\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := "---\ntitle: Guide\n---\n\n" + tt.code + "\n# Guide\n\n:::warning Live\nBody\n:::\n"
			got, err := Convert([]byte(source), "guide.md", nil)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(got), tt.code) {
				t.Fatalf("literal code changed:\n%s", got)
			}
			if strings.Contains(string(got), "# Guide") || !strings.Contains(string(got), "<Warning title=\"Live\">\nBody\n</Warning>") {
				t.Fatalf("prose was not converted:\n%s", got)
			}
		})
	}
}

func TestMDXSafeConvertsCompleteDetailsBlocks(t *testing.T) {
	for _, tt := range []struct {
		name, source, want string
	}{
		{name: "one HTML block", source: "<details>\n<summary>More</summary>\nText\n</details>\n", want: "<Accordion title=\"More\">\n\nText\n\n</Accordion>\n"},
		{name: "inline block", source: "<details><summary><code>More</code></summary>Text</details>\n", want: "<Accordion title=\"More\">\n\nText\n\n</Accordion>\n"},
		{name: "separate blocks", source: "<details>\n<summary>More</summary>\n\nText\n\n</details>\n", want: "<Accordion title=\"More\">\n\nText\n\n</Accordion>\n"},
		{name: "literal closing tag", source: "<details>\n<summary>More</summary>\n```html\n</details>\n```\n</details>\n", want: "<Accordion title=\"More\">\n\n```html\n</details>\n```\n\n</Accordion>\n"},
		{name: "JSX comment", source: "{/* <details><summary>Example</summary></details> */}\n", want: "{/* <details><summary>Example</summary></details> */}\n"},
		{name: "plain inline details", source: "Before <details>Raw</details> after.\n", want: "Before <details>Raw</details> after.\n"},
		{name: "mixed detail styles", source: "<details><summary>More</summary>Text</details>\n\nOther <details>Raw</details> after.\n", want: "<Accordion title=\"More\">\n\nText\n\n</Accordion>\n\nOther <details>Raw</details> after.\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(MDXSafe([]byte(tt.source))); got != tt.want {
				t.Fatalf("MDXSafe() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestConvertDetailsPreservesCodeAndFollowingProse(t *testing.T) {
	for _, tt := range []struct {
		name, source, code string
		accordions         int
	}{
		{name: "following prose", source: "<details>\n<summary>More</summary>\nText\n</details>\nAfter\n", accordions: 1},
		{name: "fenced example", source: "<details><summary>More</summary>\n```md\n:::literal\n# literal title\n</details>\n```\n</details>\nAfter\n", code: "```md\n:::literal\n# literal title\n</details>\n```", accordions: 1},
		{name: "inline closing example", source: "<details><summary>More</summary>\nText `</details>`.\n</details>\nAfter\n", code: "`</details>`", accordions: 1},
		{name: "attribute closing example", source: "<details><summary>More</summary>\nText <span title=\"</details>\">label</span>.\n</details>\nAfter\n", code: "<span title=\"</details>\">label</span>", accordions: 1},
		{name: "nested details", source: "<details><summary>Outer</summary><details><summary>Inner</summary>Text</details></details>After\n", accordions: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Convert([]byte("---\ntitle: Guide\n---\n\n"+tt.source), "guide.md", nil)
			if err != nil {
				t.Fatal(err)
			}
			text := string(got)
			if strings.Count(text, "<Accordion ") != tt.accordions || strings.Count(text, "</Accordion>") != tt.accordions {
				t.Fatalf("mismatched accordions:\n%s", got)
			}
			if tt.code != "" && !strings.Contains(text, tt.code) {
				t.Fatalf("literal example changed:\n%s", got)
			}
			if !strings.Contains(text, "</Accordion>\n\nAfter") {
				t.Fatalf("following prose is not outside the accordion:\n%s", got)
			}
		})
	}
}

func TestConvertUsesMarkdownTitleWithoutFrontMatter(t *testing.T) {
	source := "```python\n# Code comment\n```\n\n# OCI termination evidence\n\n[Guide](../guides/agent.md)\n"
	got, err := Convert([]byte(source), "reference/oci-termination.md", map[string]string{"guides/agent": "guides/agent.md"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"title: OCI termination evidence", "```python\n# Code comment\n```", "[Guide](../guides/agent.md)"} {
		if !strings.Contains(string(got), want) {
			t.Errorf("converted page lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(string(got), "# OCI termination evidence") {
		t.Fatal("page title is duplicated in the body")
	}
}

func TestConvertRejectsMalformedPageMetadata(t *testing.T) {
	for _, source := range []string{"---\ntitle: Guide\n", "A page without a title.\n"} {
		if _, err := Convert([]byte(source), "guide.md", nil); err == nil {
			t.Errorf("accepted malformed page %q", source)
		}
	}
}

func TestModuleRootSupportsBothWorkspaces(t *testing.T) {
	for _, prefix := range []string{"", "remediation-orchestrator"} {
		t.Run(prefix, func(t *testing.T) {
			workspace := t.TempDir()
			root := filepath.Join(workspace, prefix)
			if err := write(filepath.Join(root, "docs", "helm_docs.json"), []byte("[]")); err != nil {
				t.Fatal(err)
			}
			got, err := ModuleRoot(workspace)
			if err != nil || got != root {
				t.Fatalf("ModuleRoot() = %q, %v; want %q", got, err, root)
			}
		})
	}
	if _, err := ModuleRoot(""); err == nil {
		t.Fatal("accepted a missing Bazel workspace")
	}
}

func TestSyncRejectsPrivateReferenceBeforeChangingOutputs(t *testing.T) {
	root := t.TempDir()
	for name, content := range map[string]string{
		"docs/public-scope.json": `{"modules":{"http":"http"}}`,
		"reference.json":         `{"maestroModules":[{"name":"private-module"}]}`,
		"fern/pages/existing.md": "existing",
	} {
		if err := write(filepath.Join(root, name), []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	err := Sync(root, filepath.Join(root, "reference.json"), "", "")
	if err == nil || !strings.Contains(err.Error(), "unreviewed module") {
		t.Fatalf("error = %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, "fern/pages/existing.md"))
	if err != nil || string(got) != "existing" {
		t.Fatalf("previous output changed: %q, %v", got, err)
	}
}

func TestCanonicalSpecMergesOnlyEquivalentDefinitions(t *testing.T) {
	a := []byte(`{"paths":{"/runs":{"schema":{"$ref":"#/definitions/_.Run"}}},"definitions":{"_.Run":{"type":"object"},"pkg.Run":{"type":"object"}}}`)
	b := []byte(`{"definitions":{"pkg.Run":{"type":"object"}},"paths":{"/runs":{"schema":{"$ref":"#/definitions/pkg.Run"}}}}`)
	left, err := CanonicalSpec(a)
	if err != nil {
		t.Fatal(err)
	}
	right, err := CanonicalSpec(b)
	if err != nil || string(left) != string(right) {
		t.Fatalf("canonical specs differ: %s, %s, %v", left, right, err)
	}
	if _, err := CanonicalSpec([]byte(`{"definitions":{"_.Run":{"type":"object"},"pkg.Run":{"type":"string"}}}`)); err == nil {
		t.Fatal("merged conflicting definitions")
	}
}

func TestOperatorExportKeepsSharedDeveloperManuals(t *testing.T) {
	docs := []helmdocs.Document{
		{Source: "README.md", Page: "index", Title: "Helm", Audience: "operator"},
		{Source: "BAZEL.md", Page: "reference/bazel", Title: "Bazel", Audience: "developer"},
		{Source: "docs/quick-start/local-k8s.md", Page: "quick-start/local-k8s", Title: "Local K8s", Audience: "operator"},
	}
	operator, routes := operatorHelmDocuments(docs)
	if len(operator) != 2 || len(docs) != 3 || operator[1].Page != "quick-start/local-k8s" {
		t.Fatalf("incorrect audience selection: %+v", operator)
	}
	if strings.Contains(helmNavigation(operator), "Bazel") {
		t.Fatal("developer manual appears in operator navigation")
	}
	for _, link := range []string{
		"/docs/deployment/helm/reference/bazel#setup",
		"/docs/deployment/helm/reference/bazel.md#setup",
		"reference/bazel.md#setup",
		"reference/bazel.mdx#setup",
	} {
		source := "---\ntitle: Helm\n---\n[Build](" + link + ")\n"
		got, err := Convert([]byte(source), "deployment/helm/index.md", routes)
		if err != nil || !strings.Contains(string(got), githubSource+"helm/BAZEL.md#setup") {
			t.Fatalf("developer source link %s: %s, %v", link, got, err)
		}
	}
	if _, err := helmdocs.Load([]byte(`[{"source":"README.md","page":"index","title":"Helm","audience":"typo"}]`)); err == nil {
		t.Fatal("accepted an unknown documentation audience")
	}
}
