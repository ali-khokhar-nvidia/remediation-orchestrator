// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package fernreference

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/modulecatalog"
	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/starlarkreference"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestWritePagesPreservesModuleLifecycle(t *testing.T) {
	metadata, err := json.Marshal([]modulecatalog.Entry{
		{Name: "reviewed", Lifecycle: modulecatalog.Stable, Prerequisites: "Bring a reachable API.", Setup: "Use `{env:API_KEY}`.\n\n```toml\napi_key = \"{env:API_KEY}\"\n```"},
		{Name: "retired", Lifecycle: modulecatalog.Deprecated, Guidance: "Use replacement.run. No removal release is scheduled."},
		{Name: "client_", Family: true, Prerequisites: "Provide a client token."},
	})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := modulecatalog.Parse(metadata, []string{"fresh", "reviewed", "retired", "inventory_only"}, []string{"client_"})
	if err != nil {
		t.Fatal(err)
	}
	ref := &starlarkreference.Reference{
		Catalog:     catalog,
		CoreModules: []scriptrt.StarModuleDoc{{Name: "json"}},
		MaestroModules: []scriptrt.StarModuleDoc{
			{Name: "catalog"}, {Name: "fresh"}, {Name: "reviewed"}, {Name: "retired"}, {Name: "client_fast"}, {Name: "extension"},
		},
	}
	out := t.TempDir()
	if err := WritePages(out, ref); err != nil {
		t.Fatal(err)
	}
	read := func(t *testing.T, name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return string(data)
	}
	for name, want := range map[string][]string{
		"catalog.mdx":             {"title: \"Lifecycle and prerequisites\"", "| `fresh` | Experimental |", "| [`reviewed`](#reviewed) | Stable |", "| [`retired`](#retired) | Deprecated |", "| `inventory_only` | Experimental |", "`client_<name> (named family)`", "inherit the Experimental project default", "### reviewed", "#### Prerequisites", "Bring a reachable API.", "#### Setup"},
		"modules/catalog.mdx":     {"title: \"catalog\""},
		"modules/extension.mdx":   {"Lifecycle has not been declared for this extension module."},
		"modules/fresh.mdx":       {"**Experimental.**", "Interfaces, configuration, and behavior may change incompatibly."},
		"modules/reviewed.mdx":    {"**Stable.**", "### Prerequisites\n\nBring a reachable API.", "### Setup", "`{env:API_KEY}`", "```toml\napi_key = \"{env:API_KEY}\"\n```"},
		"modules/retired.mdx":     {"**Deprecated.**", "Use replacement.run. No removal release is scheduled."},
		"modules/client_fast.mdx": {"**Experimental.**", "Provide a client token."},
		NavFile:                   {"page: \"Lifecycle and prerequisites\"\n      slug: \"catalog\"\n      path: reference/starlark/catalog.mdx"},
	} {
		t.Run(name, func(t *testing.T) {
			got := read(t, name)
			for _, text := range want {
				if !strings.Contains(got, text) {
					t.Errorf("missing %q in %s", text, got)
				}
			}
			if strings.Contains(got, "<!--") || strings.Contains(got, "not yet open source") {
				t.Errorf("obsolete warning or HTML comment in %s", got)
			}
		})
	}
	if got := read(t, "modules/json.mdx"); strings.Contains(got, "**Experimental.**") {
		t.Fatal("core language module received an integration lifecycle")
	}
}
