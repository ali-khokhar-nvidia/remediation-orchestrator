// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsync

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/helmdocs"
)

var helmCategories = [...]struct{ dir, label string }{{"quick-start", "Quick Start"}, {"configuration", "Configuration"}, {"operations", "Operations"}, {"reference", "Reference"}}

// navFragment lists the pages as Fern navigation items. The index page is the landing
// page of the Helm section. A page in a directory goes into a section for that
// directory, placed where its first page appears in the inventory.
func helmNavigation(docs []helmdocs.Document) string {
	type section struct {
		dir   string
		label string
		docs  []helmdocs.Document
	}
	var top []any // Document for a page, *section for a directory
	sections := map[string]*section{}
	for _, doc := range docs {
		if doc.Page == "index" {
			continue
		}
		dir, rest, nested := strings.Cut(doc.Page, "/")
		if !nested {
			top = append(top, doc)
			continue
		}
		s := sections[dir]
		if s == nil {
			s = &section{dir: dir, label: dir}
			for _, category := range helmCategories {
				if category.dir == dir {
					s.label = category.label
				}
			}
			sections[dir] = s
			top = append(top, s)
		}
		s.docs = append(s.docs, helmdocs.Document{Source: doc.Source, Page: rest, Title: doc.Title})
	}

	var b strings.Builder
	fmt.Fprintf(&b, "- section: Helm\n  slug: helm\n  path: %s/index.md\n", "deployment/helm")
	if len(top) > 0 {
		b.WriteString("  contents:\n")
	}
	page := func(indent int, dir string, doc helmdocs.Document) {
		pad := strings.Repeat(" ", indent)
		slug := strings.ReplaceAll(doc.Page, "/", "-")
		file := path.Join("deployment/helm", dir, doc.Page) + ".md"
		fmt.Fprintf(&b, "%s- page: %s\n%s  slug: %s\n%s  path: %s\n", pad, strconv.Quote(doc.Title), pad, strconv.Quote(slug), pad, file)
	}
	for _, entry := range top {
		switch entry := entry.(type) {
		case helmdocs.Document:
			page(4, "", entry)
		case *section:
			fmt.Fprintf(&b, "    - section: %s\n      slug: %s\n      contents:\n", strconv.Quote(entry.label), strconv.Quote(entry.dir))
			for _, doc := range entry.docs {
				page(8, entry.dir, doc)
			}
		}
	}
	return b.String()
}
