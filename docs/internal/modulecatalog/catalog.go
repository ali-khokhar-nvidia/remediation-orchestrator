// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package modulecatalog describes module lifecycle and prerequisites without
// constructing modules, validating tenant configuration, or contacting services.
package modulecatalog

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

type Lifecycle string

const (
	Experimental Lifecycle = "Experimental"
	Stable       Lifecycle = "Stable"
	Deprecated   Lifecycle = "Deprecated"
)

func (l Lifecycle) Description() string {
	switch l {
	case Experimental:
		return "For evaluation. Interfaces, configuration, and behavior may change incompatibly."
	case Stable:
		return "Maintainer-recommended for the documented conditions and guarantees. Review prerequisites before deployment."
	case Deprecated:
		return "Avoid new adoption. Read the module's deprecation guidance."
	default:
		return ""
	}
}

// Entry contains shared catalog metadata. Prerequisites, Guidance, and Setup
// use MDX-safe Markdown: put literal placeholders such as {env:API_KEY} in
// backtick code spans or fenced code blocks, or escape prose braces and angle brackets.
type Entry struct {
	Name          string    `json:"name"`
	Family        bool      `json:"family,omitempty"`
	Lifecycle     Lifecycle `json:"lifecycle,omitempty"`
	Prerequisites string    `json:"prerequisites,omitempty"`
	Guidance      string    `json:"guidance,omitempty"`
	Setup         string    `json:"setup,omitempty"`
}

//go:embed metadata.json
var metadata []byte

// Load joins sparse metadata with linked registrations. Modules and families
// without a lifecycle override inherit the Experimental project default.
// Import modules/all in the public generator to include the complete inventory.
func Load() ([]Entry, error) {
	families := make([]string, 0)
	for _, family := range modules.RegisteredFamilies() {
		families = append(families, family.Prefix)
	}
	return Parse(metadata, modules.RegisteredNames(), families)
}

// Parse returns every registered module and family, applying sparse overrides.
// A family's designation describes its configured instances, never its siblings.
func Parse(data []byte, names, families []string) ([]Entry, error) {
	type override struct {
		Entry
		Lifecycle json.RawMessage `json:"lifecycle"`
	}
	var overrides []override
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&overrides); err != nil {
		return nil, fmt.Errorf("decode module metadata: %w", err)
	}
	if overrides == nil {
		return nil, fmt.Errorf("module metadata must contain one JSON array")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("module metadata must contain one JSON array")
	}
	type key struct {
		name   string
		family bool
	}
	inventory := make(map[key]Entry)
	for _, name := range names {
		inventory[key{name, false}] = Entry{Name: name, Lifecycle: Experimental}
	}
	for _, name := range families {
		inventory[key{name, true}] = Entry{Name: name, Family: true, Lifecycle: Experimental}
	}
	seen := make(map[key]bool)
	for _, record := range overrides {
		entry := record.Entry
		entry.Lifecycle = Experimental
		if record.Lifecycle != nil {
			if err := json.Unmarshal(record.Lifecycle, &entry.Lifecycle); err != nil {
				return nil, fmt.Errorf("decode lifecycle for %q: %w", entry.Name, err)
			}
			if string(record.Lifecycle) == "null" {
				return nil, fmt.Errorf("invalid null lifecycle for %q", entry.Name)
			}
		}
		k := key{entry.Name, entry.Family}
		if _, ok := inventory[k]; !ok {
			return nil, fmt.Errorf("metadata for unknown registration %q (family=%t)", entry.Name, entry.Family)
		}
		if seen[k] {
			return nil, fmt.Errorf("duplicate metadata for %q (family=%t)", entry.Name, entry.Family)
		}
		if entry.Lifecycle.Description() == "" {
			return nil, fmt.Errorf("invalid lifecycle %q for %q", entry.Lifecycle, entry.Name)
		}
		if entry.Lifecycle == Deprecated && strings.TrimSpace(entry.Guidance) == "" {
			return nil, fmt.Errorf("deprecated module %q needs deprecation guidance", entry.Name)
		}
		for field, value := range map[string]string{"guidance": entry.Guidance, "prerequisites": entry.Prerequisites, "setup": entry.Setup} {
			if err := validateMarkdown(value); err != nil {
				return nil, fmt.Errorf("%s for %q: %w", field, entry.Name, err)
			}
		}
		seen[k] = true
		inventory[k] = entry
	}
	entries := make([]Entry, 0, len(inventory))
	for _, entry := range inventory {
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(a, b Entry) int {
		if n := strings.Compare(a.Name, b.Name); n != 0 {
			return n
		}
		if a.Family == b.Family {
			return 0
		}
		if a.Family {
			return 1
		}
		return -1
	})
	return entries, nil
}

// validateMarkdown keeps shared Markdown literal in both MDX renderers.
func validateMarkdown(value string) error {
	// Appended prose exposes fences that would consume the next generated section.
	source := []byte(value + "\n\nmodule-catalog-field-boundary\n")
	tree := goldmark.DefaultParser().Parse(text.NewReader(source))
	return ast.Walk(tree, func(node ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch node := node.(type) {
		case *ast.CodeSpan:
			return ast.WalkSkipChildren, nil
		case *ast.CodeBlock:
			return ast.WalkStop, fmt.Errorf("use fenced code blocks instead of indented code for MDX")
		case *ast.FencedCodeBlock:
			if lines := node.Lines(); lines.Len() > 0 && lines.At(lines.Len()-1).Stop > len(value) {
				return ast.WalkStop, fmt.Errorf("close code fences before the metadata field ends")
			}
			return ast.WalkSkipChildren, nil
		case *ast.Paragraph:
			start := node.Lines().At(0).Start
			if (start == 0 || source[start-1] == '\n') &&
				(strings.HasPrefix(string(source[start:]), "import ") || strings.HasPrefix(string(source[start:]), "export ")) {
				return ast.WalkStop, fmt.Errorf("escape paragraph-leading import or export for MDX")
			}
		case *ast.RawHTML, *ast.HTMLBlock, *ast.AutoLink:
			return ast.WalkStop, fmt.Errorf("use Markdown links and escape prose angle brackets for MDX")
		case *ast.Text:
			for i := node.Segment.Start; i < node.Segment.Stop; i++ {
				if !strings.ContainsRune("{}<>", rune(source[i])) {
					continue
				}
				backslashes := 0
				for j := i - 1; j >= 0 && source[j] == '\\'; j-- {
					backslashes++
				}
				if backslashes%2 == 0 {
					return ast.WalkStop, fmt.Errorf("escape prose braces and angle brackets or use code spans for MDX")
				}
			}
		}
		return ast.WalkContinue, nil
	})
}

// Lookup uses the same exact-registration precedence as module loading.
// An exact registration never inherits another registration's family override.
func Lookup(entries []Entry, name string) (Entry, bool) {
	return lookup(entries, name, modules.RegisteredNames())
}

func lookup(entries []Entry, name string, exactRegistrations []string) (Entry, bool) {
	for _, entry := range entries {
		if !entry.Family && entry.Name == name {
			return entry, true
		}
	}
	if slices.Contains(exactRegistrations, name) {
		return Entry{}, false
	}
	for _, entry := range entries {
		if entry.Family && strings.HasPrefix(name, entry.Name) {
			return entry, true
		}
	}
	return Entry{}, false
}

func Notice(entry Entry) string {
	return notice(entry, "###")
}

func notice(entry Entry, heading string) string {
	text := "**" + string(entry.Lifecycle) + ".** " + entry.Lifecycle.Description()
	if entry.Guidance != "" {
		text += "\n\n" + entry.Guidance
	}
	if entry.Prerequisites != "" {
		text += "\n\n" + heading + " Prerequisites\n\n" + entry.Prerequisites
	}
	if entry.Setup != "" {
		text += "\n\n" + heading + " Setup\n\n" + entry.Setup
	}
	return text + "\n\n"
}

func hasGuidance(entry Entry) bool {
	return entry.Prerequisites != "" || entry.Guidance != "" || entry.Setup != ""
}

// Markdown generates the repository index without individual module sections.
func Markdown(entries []Entry) string {
	return markdown(entries, false)
}

// ReferenceMarkdown includes module summaries, prerequisites and setup for the docs.
func ReferenceMarkdown(entries []Entry) string {
	return markdown(entries, true)
}

func markdown(entries []Entry, detailed bool) string {
	var b strings.Builder
	b.WriteString("# Module catalog\n\n<!-- Generated by docs/cmd/genstarlarkreference using module registrations and docs/internal/modulecatalog/metadata.json. -->\n\n")
	b.WriteString("Modules and named families inherit the Experimental project default unless they declare an override. The inventory below shows each lifecycle. Check module prerequisites and validate the module in your environment before use.\n\n")
	b.WriteString("| Lifecycle | Meaning |\n| --- | --- |\n")
	for _, lifecycle := range []Lifecycle{Experimental, Stable, Deprecated} {
		fmt.Fprintf(&b, "| %s | %s |\n", lifecycle, lifecycle.Description())
	}
	b.WriteString("\n## Registered modules\n\n| Configuration name | Lifecycle |\n| --- | --- |\n")
	for _, entry := range entries {
		name := entry.Name
		anchor := strings.ToLower(entry.Name)
		if entry.Family {
			name += "<name> (named family)"
			anchor += "-named-instances"
		}
		label := "`" + name + "`"
		if detailed && hasGuidance(entry) {
			label = "[" + label + "](#" + anchor + ")"
		}
		fmt.Fprintf(&b, "| %s | %s |\n", label, entry.Lifecycle)
	}
	b.WriteString("\nNames are configuration registrations. They can differ from Go package names. Named families accept operator-chosen suffixes. The family lifecycle applies to those instances. Exact registrations use their own overrides or the project default. Builtins and auto-loaded registrations also appear in this inventory.\n")
	if !detailed {
		return b.String()
	}
	b.WriteString("\n## Module guidance\n\n")
	for _, entry := range entries {
		if !hasGuidance(entry) {
			continue
		}
		name := entry.Name
		if entry.Family {
			name += " (named instances)"
		}
		fmt.Fprintf(&b, "### %s\n\n%s", name, notice(entry, "####"))
	}
	return b.String()
}
