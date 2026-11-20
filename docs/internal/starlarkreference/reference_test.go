// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package starlarkreference

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bazelbuild/rules_go/go/runfiles"

	"github.com/dsx-ai-factory/remediation-orchestrator/docs/internal/modulecatalog"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

var specRunfilePath string

func TestGenerateIncludesExpectedSections(t *testing.T) {
	ref, err := Generate(loadSpecDocs(t))
	if err != nil {
		t.Fatalf("Generate() failed: %v", err)
	}

	if ref.SchemaVersion != 2 {
		t.Fatalf("SchemaVersion = %d, want 2", ref.SchemaVersion)
	}
	if len(ref.Language.Functions) == 0 {
		t.Fatal("expected language functions")
	}
	if len(ref.CoreModules) != 3 {
		t.Fatalf("CoreModules length = %d, want 3", len(ref.CoreModules))
	}
	if ref.MaestroGlobals.Name != "" {
		t.Fatalf("MaestroGlobals.Name = %q, want empty builtin module name", ref.MaestroGlobals.Name)
	}

	assertFunction(t, ref.MaestroGlobals.Functions, "register_workflow")
	assertFunction(t, ref.MaestroGlobals.Functions, "sleep")
	assertFunction(t, ref.MaestroGlobals.Functions, "result")
	assertFunction(t, ref.MaestroGlobals.Functions, "ok")
	assertFunction(t, ref.MaestroGlobals.Functions, "err")
	assertType(t, ref.MaestroGlobals.Types, "Result")
}

func TestGenerateIncludesConfiguredMaestroModules(t *testing.T) {
	ref, err := Generate(loadSpecDocs(t), `
[modules.http]
timeout = "5s"
`)
	if err != nil {
		t.Fatalf("Generate() failed: %v", err)
	}

	assertModule(t, ref.MaestroModules, "http")
	assertModule(t, ref.MaestroModules, "temporal")
	assertModule(t, ref.MaestroModules, "featureflags")
}

func TestMarshalIsStableJSON(t *testing.T) {
	ref, err := Generate(loadSpecDocs(t))
	if err != nil {
		t.Fatalf("Generate() failed: %v", err)
	}

	got, err := Marshal(ref)
	if err != nil {
		t.Fatalf("Marshal() failed: %v", err)
	}
	if !json.Valid(got) {
		t.Fatalf("Marshal() produced invalid JSON: %s", got)
	}
	if got[len(got)-1] != '\n' {
		t.Fatal("Marshal() output should end with newline")
	}
}

func TestWritePagesUsesCategoryRoutes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "starlark")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("MkdirAll() failed: %v", err)
	}
	staleFiles := []string{
		"index.mdx",
		"language.mdx",
		"built-ins.mdx",
		"core-modules.mdx",
		"maestro-globals.mdx",
		"globals/index.mdx",
		"built-ins/type-methods/string.mdx",
	}
	for _, staleFile := range staleFiles {
		path := filepath.Join(dir, staleFile)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("MkdirAll() failed: %v", err)
		}
		if err := os.WriteFile(path, []byte("stale"), 0o644); err != nil {
			t.Fatalf("WriteFile() failed: %v", err)
		}
	}

	ref, err := Generate(loadSpecDocs(t))
	if err != nil {
		t.Fatalf("Generate() failed: %v", err)
	}

	if err := WritePages(dir, ref); err != nil {
		t.Fatalf("WritePages() failed: %v", err)
	}

	globalsPage := filepath.Join(dir, "globals", "overview.mdx")
	content, readErr := os.ReadFile(globalsPage)
	if readErr != nil {
		t.Fatalf("ReadFile(%q) failed: %v", globalsPage, readErr)
	}
	if !strings.Contains(string(content), "# Globals") {
		t.Fatalf("globals page did not contain expected heading: %s", content)
	}
	generatedFiles := []string{
		"overview.mdx",
		"globals/overview.mdx",
		"globals/constants.mdx",
		"globals/language-functions.mdx",
		"globals/maestro.mdx",
		"modules/overview.mdx",
		"modules/math.mdx",
		"types/overview.mdx",
		"types/dict.mdx",
		"types/result.mdx",
	}
	for _, generatedFile := range generatedFiles {
		if _, err := os.Stat(filepath.Join(dir, generatedFile)); err != nil {
			t.Fatalf("%s should be generated, got err %v", generatedFile, err)
		}
	}
	expectedEditSources := map[string]string{
		"overview.mdx":          pageGeneratorSourcePath,
		"globals/constants.mdx": pageGeneratorSourcePath,
		"globals/maestro.mdx":   referenceGeneratorSourcePath,
		"modules/math.mdx":      coreBuiltinDocsSourcePath,
		"types/workflow.mdx":    "modules/workflows/workflows.go",
	}
	for generatedFile, sourcePath := range expectedEditSources {
		content, err := os.ReadFile(filepath.Join(dir, generatedFile))
		if err != nil {
			t.Fatalf("ReadFile(%q) failed: %v", generatedFile, err)
		}
		expectedEditURL := "custom_edit_url: " + githubEditBaseURL + sourcePath
		if !strings.Contains(string(content), expectedEditURL) {
			t.Errorf("%s did not contain %q", generatedFile, expectedEditURL)
		}
	}
	if err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() || filepath.Ext(path) != ".mdx" {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !strings.Contains(string(content), "custom_edit_url: ") {
			t.Errorf("%s did not contain a custom edit URL", path)
		}
		return nil
	}); err != nil {
		t.Fatalf("Walk(%q) failed: %v", dir, err)
	}
	for _, staleFile := range staleFiles {
		if _, err := os.Stat(filepath.Join(dir, staleFile)); !os.IsNotExist(err) {
			t.Fatalf("%s should not be generated, got err %v", staleFile, err)
		}
	}
}

func TestWritePagesRejectsDuplicateTypePages(t *testing.T) {
	ref := &Reference{
		MaestroGlobals: scriptrt.StarModuleDoc{
			Types: []scriptrt.StarTypeDoc{{
				Name: "Duplicate",
				Location: &scriptrt.SourceLocation{
					File: "sdk/scriptrt/duplicate.go",
				},
			}},
		},
		MaestroModules: []scriptrt.StarModuleDoc{{
			Name: "example",
			Types: []scriptrt.StarTypeDoc{{
				Name: "Duplicate",
				Location: &scriptrt.SourceLocation{
					File: "modules/example/example.go",
				},
			}},
		}},
	}

	err := WritePages(filepath.Join(t.TempDir(), "starlark"), ref)
	if err == nil {
		t.Fatal("WritePages() succeeded, want duplicate page error")
	}
	if !strings.Contains(err.Error(), `duplicate generated page path "types/duplicate.mdx"`) {
		t.Fatalf("WritePages() error = %v, want duplicate type page path", err)
	}
}

func TestLanguageCatalogCoversUniverse(t *testing.T) {
	ref := languageReference(loadSpecDocs(t))
	documented := make(map[string]bool)
	for _, constant := range ref.Constants {
		documented[constant.Name] = true
	}
	for _, fn := range ref.Functions {
		documented[fn.Name] = true
	}

	for _, name := range slices.Sorted(maps.Keys(starlark.Universe)) {
		if !documented[name] {
			t.Errorf("missing language doc for starlark.Universe name %q", name)
		}
	}
}

func TestSpecDocsIncludeVendoredSections(t *testing.T) {
	specDocs := loadSpecDocs(t)
	for _, name := range []string{"None", "True", "False", "abs", "dict", "range"} {
		if _, ok := specDocs.Symbols[name]; !ok {
			t.Errorf("missing spec docs for symbol %q", name)
		}
	}
	if _, ok := specDocs.Methods["dict"]["get"]; !ok {
		t.Errorf("missing spec docs for dict.get")
	}
	if _, ok := specDocs.Methods["string"]["split"]; !ok {
		t.Errorf("missing spec docs for string.split")
	}
}

func TestLanguageCatalogCoversBuiltinTypeMethods(t *testing.T) {
	ref := languageReference(loadSpecDocs(t))
	typeMethods := make(map[string]map[string]bool)
	for _, typ := range ref.Types {
		typeMethods[typ.Name] = make(map[string]bool)
		for _, method := range typ.Methods {
			typeMethods[typ.Name][method.Name] = true
		}
	}

	tests := []struct {
		typeName string
		names    []string
	}{
		{typeName: "bytes", names: starlark.Bytes("x").AttrNames()},
		{typeName: "dict", names: starlark.NewDict(0).AttrNames()},
		{typeName: "list", names: starlark.NewList(nil).AttrNames()},
		{typeName: "set", names: starlark.NewSet(0).AttrNames()},
		{typeName: "string", names: starlark.String("x").AttrNames()},
	}

	for _, tt := range tests {
		t.Run(tt.typeName, func(t *testing.T) {
			documented, ok := typeMethods[tt.typeName]
			if !ok {
				t.Fatalf("missing type docs for %s", tt.typeName)
			}
			for _, name := range tt.names {
				if !documented[name] {
					t.Errorf("missing method doc for %s.%s", tt.typeName, name)
				}
			}
		})
	}
}

func assertFunction(t *testing.T, docs []scriptrt.StarFnDoc, name string) {
	t.Helper()
	for _, doc := range docs {
		if doc.Name == name {
			return
		}
	}
	t.Fatalf("missing function %q", name)
}

func assertModule(t *testing.T, docs []scriptrt.StarModuleDoc, name string) {
	t.Helper()
	for _, doc := range docs {
		if doc.Name == name {
			return
		}
	}
	t.Fatalf("missing module %q", name)
}

func loadSpecDocs(t *testing.T) SpecDocs {
	t.Helper()
	if specRunfilePath == "" {
		t.Fatal("specRunfilePath is not set")
	}
	rf, err := runfiles.New()
	if err != nil {
		t.Fatalf("runfiles.New() failed: %v", err)
	}
	path, err := rf.Rlocation(specRunfilePath)
	if err != nil {
		t.Fatalf("Rlocation(%q) failed: %v", specRunfilePath, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) failed: %v", path, err)
	}
	return ParseSpecDocs(data)
}

func assertType(t *testing.T, docs []scriptrt.StarTypeDoc, name string) {
	t.Helper()
	for _, doc := range docs {
		if doc.Name == name {
			return
		}
	}
	t.Fatalf("missing type %q", name)
}

func TestModulePageUsesSharedLifecycleAndPrerequisites(t *testing.T) {
	catalog, err := modulecatalog.Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"llm", "runbooks", "insights", "datainsight"} {
		entry, _ := modulecatalog.Lookup(catalog, name)
		page := modulePage(scriptrt.StarModuleDoc{Name: name}, 2, true, catalog...)
		if !strings.Contains(page, modulecatalog.Notice(entry)) {
			t.Errorf("%s page omitted shared guidance", name)
		}
		if strings.Contains(page, "not yet open source") {
			t.Errorf("%s page retains blanket warning", name)
		}
	}
	defaults, err := modulecatalog.Parse([]byte(`[]`), []string{"extension"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	extension := modulePage(scriptrt.StarModuleDoc{Name: "extension"}, 2, true, defaults...)
	if !strings.Contains(extension, "**Experimental.**") || strings.Contains(extension, "Lifecycle has not been declared") {
		t.Fatal("registered extension did not inherit the project lifecycle")
	}
	unregistered := modulePage(scriptrt.StarModuleDoc{Name: "unregistered"}, 2, true, defaults...)
	if strings.Contains(unregistered, "Experimental") || !strings.Contains(unregistered, "Lifecycle has not been declared") {
		t.Fatal("unregistered module inherited a lifecycle")
	}
}

func TestCatalogPageDoesNotCollideWithModule(t *testing.T) {
	ref := &Reference{MaestroModules: []scriptrt.StarModuleDoc{{Name: "catalog"}}}
	out := t.TempDir()
	if err := WritePages(out, ref); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"catalog.mdx": "# Module catalog", "modules/catalog.mdx": "# catalog"} {
		data, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), want) {
			t.Fatalf("%s missing %q", name, want)
		}
	}
}
