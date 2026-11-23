// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package fernreference

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/modulecatalog"
	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/starlarkreference"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// NavFile is the navigation fragment written beside the pages. Its paths are
// relative to the documentation root, below NavRoot.
const (
	NavFile = "nav.yml"
	NavRoot = "reference/starlark"
)

// WritePages writes the reference as Fern MDX pages plus a navigation fragment.
// Each member's signature, parameters and return values are rendered into the
// page, so the pages need no client-side data.
func WritePages(outDir string, ref *starlarkreference.Reference) error {
	if outDir == "" {
		return fmt.Errorf("docs output directory is required")
	}
	if ref == nil {
		return fmt.Errorf("reference is required")
	}
	if err := os.RemoveAll(outDir); err != nil {
		return fmt.Errorf("clean docs output directory: %w", err)
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("create docs output directory: %w", err)
	}

	pages := map[string]string{
		"overview.mdx":         overviewPage(ref),
		"catalog.mdx":          catalogPage(ref.Catalog),
		"globals.mdx":          globalsPage(ref.MaestroGlobals),
		"modules/overview.mdx": modulesOverviewPage(ref.CoreModules, ref.MaestroModules),
		"types/overview.mdx":   typesOverviewPage(allMaestroTypes(ref)),
	}

	for _, module := range ref.CoreModules {
		if err := addGeneratedPage(pages, fmt.Sprintf("modules/%s.mdx", pageName(module.Name)), modulePage(module, false)); err != nil {
			return err
		}
	}
	for _, module := range ref.MaestroModules {
		if err := addGeneratedPage(pages, fmt.Sprintf("modules/%s.mdx", pageName(module.Name)), modulePage(module, true, ref.Catalog...)); err != nil {
			return err
		}
	}
	for _, typ := range allMaestroTypes(ref) {
		if err := addGeneratedPage(pages, fmt.Sprintf("types/%s.mdx", pageName(typ.Name)), maestroTypePage(typ)); err != nil {
			return err
		}
	}
	pages[NavFile] = navFragment(ref)

	for name, content := range pages {
		content = withComponentImports(name, content)
		lines := strings.Split(content, "\n")
		for i, line := range lines {
			if strings.TrimSpace(line) == "" {
				lines[i] = ""
			}
		}
		content = strings.Join(lines, "\n")
		content = strings.TrimRight(content, "\n") + "\n"
		path := filepath.Join(outDir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return fmt.Errorf("create docs output directory: %w", err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
	}
	return nil
}

func addGeneratedPage(pages map[string]string, name, content string) error {
	if _, ok := pages[name]; ok {
		return fmt.Errorf("duplicate generated page path %q", name)
	}
	pages[name] = content
	return nil
}

func allMaestroTypes(ref *starlarkreference.Reference) []scriptrt.StarTypeDoc {
	types := make([]scriptrt.StarTypeDoc, 0, len(ref.MaestroGlobals.Types))
	types = append(types, ref.MaestroGlobals.Types...)
	for _, module := range ref.MaestroModules {
		types = append(types, module.Types...)
	}
	return types
}

// navFragment lists the pages as Fern navigation items. Pages keep the order the
// reference defines; the overview of each section is its landing page.
func navFragment(ref *starlarkreference.Reference) string {
	var b strings.Builder
	item := func(indent int, name, slug, path string) {
		pad := strings.Repeat(" ", indent)
		fmt.Fprintf(&b, "%s- page: %s\n%s  slug: %s\n%s  path: %s/%s\n", pad, strconv.Quote(name), pad, strconv.Quote(slug), pad, NavRoot, path)
	}
	section := func(name, slug, path string) {
		fmt.Fprintf(&b, "    - section: %s\n      slug: %s\n      path: %s/%s\n      contents:\n", strconv.Quote(name), strconv.Quote(slug), NavRoot, path)
	}

	fmt.Fprintf(&b, "- section: Starlark\n  slug: starlark\n  path: %s/overview.mdx\n  contents:\n", NavRoot)

	item(4, "Globals", "globals", "globals.mdx")

	item(4, "Lifecycle and prerequisites", "catalog", "catalog.mdx")
	section("Modules", "modules", "modules/overview.mdx")
	for _, module := range ref.CoreModules {
		item(8, module.Name, pageName(module.Name), fmt.Sprintf("modules/%s.mdx", pageName(module.Name)))
	}
	for _, module := range ref.MaestroModules {
		item(8, module.Name, pageName(module.Name), fmt.Sprintf("modules/%s.mdx", pageName(module.Name)))
	}

	section("Types", "types", "types/overview.mdx")
	for _, typ := range allMaestroTypes(ref) {
		item(8, typ.Name, pageName(typ.Name), fmt.Sprintf("types/%s.mdx", pageName(typ.Name)))
	}
	return b.String()
}

// components are the MDX components of fern/components that member pages use.
var components = []string{"StarlarkMember", "StarlarkParams", "StarlarkParam"}

// withComponentImports adds the imports for the components a page uses after its
// front matter. Fern resolves them from the fern/components directory with a
// path relative to the page, counted back to the Fern root.
func withComponentImports(name, content string) string {
	if !strings.Contains(content, "<StarlarkMember") {
		return content
	}
	prefix := strings.Repeat("../", strings.Count(NavRoot+"/"+name, "/")+1)
	var imports strings.Builder
	for _, component := range components {
		if strings.Contains(content, "<"+component) {
			fmt.Fprintf(&imports, "import { %s } from %q;\n", component, prefix+"components/"+component)
		}
	}
	const end = "\n---\n\n"
	i := strings.Index(content, end)
	if i < 0 {
		return content
	}
	i += len(end)
	if commentEnd := strings.Index(content[i:], "*/}\n\n"); commentEnd >= 0 {
		i += commentEnd + len("*/}\n\n")
	}
	return content[:i] + imports.String() + "\n" + content[i:]
}

func frontMatter(title string) string {
	return fmt.Sprintf("---\ntitle: %s\n---\n\n", strconv.Quote(title)) + `{/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */}

`
}

func overviewPage(ref *starlarkreference.Reference) string {
	var b strings.Builder
	b.WriteString(frontMatter("Starlark Reference"))
	b.WriteString(`Use this reference to look up the globals, modules, and types that Remediation Orchestrator adds to workflow scripts. It does not document the Starlark language.

## Globals

Top-level names the orchestrator provides without loading a module: see [Globals](./globals.mdx).

## Modules

Modules that scripts call by name, such as ` + "`slurm.drain_node(...)`" + `. Some modules are available to every script. Others must be enabled in your Remediation Orchestrator config, and their reference pages note this requirement.

`)
	for _, module := range ref.CoreModules {
		fmt.Fprintf(&b, "- [%s](./modules/%s.mdx)\n", module.Name, pageName(module.Name))
	}
	for _, module := range ref.MaestroModules {
		fmt.Fprintf(&b, "- [%s](./modules/%s.mdx)\n", module.Name, pageName(module.Name))
	}
	b.WriteString(`
## Types

Types returned by Remediation Orchestrator globals and modules.

`)
	writeTypeLinks(&b, "./types/", allMaestroTypes(ref))
	return b.String()
}

func globalsPage(module scriptrt.StarModuleDoc) string {
	var b strings.Builder
	b.WriteString(frontMatter("Globals"))
	b.WriteString("Globals provided by the orchestrator, available without loading a module.\n\n")
	writeMemberList(&b, functionMemberNames(module.Functions))
	for _, fn := range module.Functions {
		writeFunction(&b, fn, "")
	}
	return b.String()
}

func modulesOverviewPage(coreModules []scriptrt.StarModuleDoc, maestroModules []scriptrt.StarModuleDoc) string {
	var b strings.Builder
	b.WriteString(frontMatter("Modules"))
	b.WriteString("Modules available to Remediation Orchestrator workflow scripts.\n\n")
	if len(coreModules) > 0 {
		b.WriteString("## Core Modules\n\n")
		for _, module := range coreModules {
			fmt.Fprintf(&b, "- [%s](./%s.mdx): %s\n", module.Name, pageName(module.Name), mdxText(module.Doc))
		}
		b.WriteString("\n")
	}
	if len(maestroModules) > 0 {
		b.WriteString("## Remediation Orchestrator Modules\n\n")
	}
	for _, module := range maestroModules {
		fmt.Fprintf(&b, "- [%s](./%s.mdx): %s\n", module.Name, pageName(module.Name), mdxText(module.Doc))
	}
	return b.String()
}

func catalogPage(entries []modulecatalog.Entry) string {
	content := strings.TrimPrefix(modulecatalog.ReferenceMarkdown(entries), "# Module catalog\n\n")
	content = strings.Replace(content, "<!-- Generated by docs/cmd/genstarlarkreference using module registrations and docs/internal/modulecatalog/metadata.json. -->", "{/* Generated by docs/cmd/genstarlarkreference using module registrations and docs/internal/modulecatalog/metadata.json. */}", 1)
	return frontMatter("Lifecycle and prerequisites") + content
}

func modulePage(module scriptrt.StarModuleDoc, isMaestro bool, catalog ...modulecatalog.Entry) string {
	var b strings.Builder
	b.WriteString(frontMatter(module.Name))
	if isMaestro {
		if entry, ok := modulecatalog.Lookup(catalog, module.Name); ok {
			b.WriteString(modulecatalog.Notice(entry))
		} else {
			b.WriteString("Lifecycle has not been declared for this extension module.\n\n")
		}
	}
	if isMaestro && !module.AutoLoaded {
		b.WriteString(`<Note>
This module must be enabled in your Remediation Orchestrator config before it is available to scripts.
</Note>

`)
	}
	fmt.Fprintf(&b, "%s\n\n", mdxText(module.Doc))

	writeMemberList(&b, moduleMemberNames(module))
	for _, constant := range module.Constants {
		writeGeneric(&b, constant, module.Name+"."+constant.Name)
	}
	for _, fn := range module.Functions {
		writeFunction(&b, fn, module.Name)
	}
	return b.String()
}

func typesOverviewPage(maestroTypes []scriptrt.StarTypeDoc) string {
	var b strings.Builder
	b.WriteString(frontMatter("Types"))
	b.WriteString("Types returned by Remediation Orchestrator globals and modules.\n\n")
	writeTypeLinks(&b, "./", maestroTypes)
	return b.String()
}

func maestroTypePage(typ scriptrt.StarTypeDoc) string {
	var b strings.Builder
	b.WriteString(frontMatter(typ.Name))
	fmt.Fprintf(&b, "%s\n\n", mdxText(typ.Doc))

	writeMemberList(&b, typeMemberNames(typ))
	for _, attr := range typ.Attributes {
		writeGeneric(&b, attr, typ.Name+"."+attr.Name)
	}
	for _, fn := range typ.Functions {
		writeFunction(&b, fn, typ.Name)
	}
	return b.String()
}

func writeTypeLinks(b *strings.Builder, prefix string, maestroTypes []scriptrt.StarTypeDoc) {
	for _, typ := range maestroTypes {
		fmt.Fprintf(b, "- [%s](%s%s.mdx): %s\n", typ.Name, prefix, pageName(typ.Name), mdxText(typ.Doc))
	}
}

func writeMemberList(b *strings.Builder, names []string) {
	b.WriteString("## Members\n\n")
	if len(names) == 0 {
		b.WriteString("No members.\n\n")
		return
	}
	for _, name := range names {
		fmt.Fprintf(b, "- [%s](#%s)\n", name, anchorName(name))
	}
	b.WriteString("\n")
}

// writeGeneric renders a constant or attribute with the StarlarkMember component.
func writeGeneric(b *strings.Builder, doc scriptrt.StarGenericDoc, signature string) {
	fmt.Fprintf(b, "## %s\n\n", headingText(doc.Name))
	fmt.Fprintf(b, "<StarlarkMember signature=%s%s>\n%s\n</StarlarkMember>\n\n", attr(signature), typeAttr(doc.Type), inlineText(doc.Doc))
}

// writeFunction renders a function with the StarlarkMember, StarlarkParams and
// StarlarkParam components that fern/components defines.
func writeFunction(b *strings.Builder, fn scriptrt.StarFnDoc, prefix string) {
	fmt.Fprintf(b, "## %s\n\n", headingText(fn.Name))
	fmt.Fprintf(b, "<StarlarkMember signature=%s>\n%s\n\n", attr(formatFunctionSignature(fn, prefix)), inlineText(fn.Doc))
	writeParams(b, "Parameters", fn.Params)
	writeParams(b, "Returns", fn.Returns)
	b.WriteString("</StarlarkMember>\n\n")
}

func writeParams(b *strings.Builder, label string, docs []scriptrt.StarGenericDoc) {
	if len(docs) == 0 {
		return
	}
	fmt.Fprintf(b, "<StarlarkParams label=%s>\n", attr(label))
	for _, doc := range docs {
		optional := ""
		if doc.Optional != nil && *doc.Optional {
			optional = " optional"
		}
		fmt.Fprintf(b, "<StarlarkParam name=%s%s%s>%s</StarlarkParam>\n", attr(doc.Name), typeAttr(doc.Type), optional, inlineText(doc.Doc))
	}
	b.WriteString("</StarlarkParams>\n\n")
}

// typeAttr is the type attribute of a component, or nothing for an empty type.
func typeAttr(typ string) string {
	if typ == "" {
		return ""
	}
	return " type=" + attr(typ)
}

func formatFunctionSignature(fn scriptrt.StarFnDoc, prefix string) string {
	if prefix != "" {
		prefix += "."
	}
	params := make([]string, 0, len(fn.Params))
	for _, param := range fn.Params {
		name := param.Name
		if param.Optional != nil && *param.Optional {
			name += "?"
		}
		params = append(params, name)
	}
	return fmt.Sprintf("%s%s(%s)", prefix, fn.Name, strings.Join(params, ", "))
}

func functionMemberNames(functions []scriptrt.StarFnDoc) []string {
	names := make([]string, 0, len(functions))
	for _, fn := range functions {
		names = append(names, fn.Name)
	}
	return names
}

func moduleMemberNames(module scriptrt.StarModuleDoc) []string {
	names := make([]string, 0, len(module.Constants)+len(module.Functions))
	for _, constant := range module.Constants {
		names = append(names, constant.Name)
	}
	for _, fn := range module.Functions {
		names = append(names, fn.Name)
	}
	return names
}

func typeMemberNames(typ scriptrt.StarTypeDoc) []string {
	names := make([]string, 0, len(typ.Attributes)+len(typ.Functions))
	for _, attr := range typ.Attributes {
		names = append(names, attr.Name)
	}
	for _, fn := range typ.Functions {
		names = append(names, fn.Name)
	}
	return names
}

// mdxText escapes text for MDX prose.
func mdxText(s string) string {
	replacer := strings.NewReplacer(
		"\\", "\\\\",
		"{", "\\{",
		"}", "\\}",
		"<", "&lt;",
		">", "&gt;",
	)
	// Paired code spans stay literal, as in escapeOutsideCode.
	parts := strings.Split(s, "`")
	if len(parts)%2 == 0 {
		return replacer.Replace(s)
	}
	for i := 0; i < len(parts); i += 2 {
		parts[i] = replacer.Replace(parts[i])
	}
	return strings.Join(parts, "`")
}

// headingText escapes a member name for an MDX heading.
func headingText(s string) string {
	return mdxText(s)
}

var plainEscaper = strings.NewReplacer(
	"\\", "\\\\",
	"*", "\\*",
	"_", "\\_",
	"`", "\\`",
	"~", "\\~",
	"[", "\\[",
	"]", "\\]",
	"{", "\\{",
	"}", "\\}",
	"<", "&lt;",
	">", "&gt;",
)

// escapeOutsideCode escapes s except inside paired backtick code spans, where
// MDX treats braces and angle brackets literally and a backslash would show.
func escapeOutsideCode(s string) string {
	parts := strings.Split(s, "`")
	if len(parts)%2 == 0 {
		// Unpaired backtick: escape everything so it stays literal.
		return plainEscaper.Replace(s)
	}
	for i, p := range parts {
		if i%2 == 0 {
			parts[i] = plainEscaper.Replace(p)
		}
	}
	return strings.Join(parts, "`")
}

// inlineText renders documentation as plain text on one line, as the reference
// shows it: Markdown characters in a description such as "PHASE_*" stay literal.
func inlineText(s string) string {
	s = escapeOutsideCode(strings.Join(strings.Fields(s), " "))
	// A leading marker would start a heading, list or quote.
	if strings.HasPrefix(s, "#") || strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") || strings.HasPrefix(s, "|") {
		s = "\\" + s
	}
	return s
}

// attr quotes a component attribute value.
func attr(s string) string {
	return `"` + strings.NewReplacer("&", "&amp;", `"`, "&quot;", "<", "&lt;", ">", "&gt;").Replace(strings.Join(strings.Fields(s), " ")) + `"`
}

func pageName(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, " ", "-"))
}

func anchorName(s string) string {
	return pageName(s)
}
