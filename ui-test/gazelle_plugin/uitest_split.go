// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package gazelle_plugin implements a Gazelle plugin that manages per-spec
// UI test targets. It reads *.spec.ts files from the tests/ directory and
// generates individual Bazel-backed spec rules in tests/BUILD.bazel, plus a
// test_suite grouping them. User-added per-spec overrides (flaky, size, etc.)
// are preserved across gazelle re-runs via the standard merge behavior.
package gazelle_plugin

import (
	"flag"
	"os"
	"sort"
	"strings"

	"github.com/bazel-contrib/bazel-gazelle/v2/label"
	"github.com/bazel-contrib/bazel-gazelle/v2/rule"
	"github.com/bazelbuild/bazel-gazelle/config"
	"github.com/bazelbuild/bazel-gazelle/language"
	"github.com/bazelbuild/bazel-gazelle/repo"
	"github.com/bazelbuild/bazel-gazelle/resolve"
)

const (
	languageName           = "maestro_uitest_split"
	uiSpecTestKind         = "ui_spec_test"
	docsPortalSpecTestKind = "docs_portal_spec_test"
	testSuiteKind          = "test_suite"
	uiSpecTestLoad         = ":ui_spec_test.bzl"
	docsPortalSpecTestLoad = ":docs_portal_spec_test.bzl"
	docsPortalSpec         = "docs-portal.spec.ts"
	// The tests/ sub-package where spec targets are generated.
	testsBuildPath = "ui-test/tests"
	// The parent package — used by Fix() to clean up old rules during migration.
	parentBuildPath = "ui-test"
)

// NewLanguage returns a new instance of the ui-test split plugin.
func NewLanguage() language.Language {
	return &uitestLang{}
}

type uitestLang struct{}

func (u *uitestLang) Name() string { return languageName }

func (u *uitestLang) Kinds() map[string]rule.KindInfo {
	return map[string]rule.KindInfo{
		uiSpecTestKind: {
			MatchAttrs: []string{"name"},
			NonEmptyAttrs: map[string]bool{
				"spec_file": true,
			},
			MergeableAttrs: map[string]bool{
				"spec_file": true,
				"srcs":      true,
			},
		},
		docsPortalSpecTestKind: {
			MatchAttrs: []string{"name"},
			NonEmptyAttrs: map[string]bool{
				"spec_file": true,
			},
			MergeableAttrs: map[string]bool{
				"spec_file": true,
			},
		},
		testSuiteKind: {
			MatchAttrs: []string{"name"},
			MergeableAttrs: map[string]bool{
				"tests": true,
			},
		},
	}
}

func (u *uitestLang) Loads() []rule.LoadInfo {
	return []rule.LoadInfo{
		{
			Name:    uiSpecTestLoad,
			Symbols: []string{uiSpecTestKind},
		},
		{
			Name:    docsPortalSpecTestLoad,
			Symbols: []string{docsPortalSpecTestKind},
		},
	}
}

func (u *uitestLang) RegisterFlags(fs *flag.FlagSet, cmd string, c *config.Config) {}
func (u *uitestLang) CheckFlags(fs *flag.FlagSet, c *config.Config) error          { return nil }
func (u *uitestLang) KnownDirectives() []string                                    { return nil }
func (u *uitestLang) Configure(c *config.Config, rel string, f *rule.File)         {}

func (u *uitestLang) GenerateRules(args language.GenerateArgs) language.GenerateResult {
	if args.Rel != testsBuildPath {
		return language.GenerateResult{}
	}

	// Spec files are co-located in the same directory as this BUILD.
	specs := discoverSpecs(args.Dir)
	if len(specs) == 0 {
		return language.GenerateResult{}
	}

	var gen []*rule.Rule
	var imports []any
	var testTargets []string

	for _, spec := range specs {
		name := strings.TrimSuffix(spec, ".spec.ts") + "-ui-test"
		testTargets = append(testTargets, ":"+name)

		kind := uiSpecTestKind
		if spec == docsPortalSpec {
			kind = docsPortalSpecTestKind
		}
		r := rule.NewRule(kind, name)
		r.SetAttr("spec_file", spec)
		if kind == uiSpecTestKind {
			r.SetAttr("srcs", []string{":ui-test-binary"})
		}
		gen = append(gen, r)
		imports = append(imports, nil)
	}

	// test_suite grouping all per-spec targets
	suite := rule.NewRule(testSuiteKind, "ui-test")
	suite.SetAttr("tests", testTargets)
	suite.SetAttr("visibility", []string{"//visibility:public"})
	gen = append(gen, suite)
	imports = append(imports, nil)

	// Mark existing ui_spec_test rules for deletion if their spec no longer exists
	var empty []*rule.Rule
	if args.File != nil {
		specSet := make(map[string]bool, len(specs))
		for _, spec := range specs {
			specSet[spec] = true
		}
		for _, r := range args.File.Rules {
			if r.Kind() == uiSpecTestKind || r.Kind() == docsPortalSpecTestKind {
				if specFile := r.AttrString("spec_file"); specFile != "" && !specSet[specFile] {
					empty = append(empty, rule.NewRule(r.Kind(), r.Name()))
				}
			}
		}
	}

	return language.GenerateResult{
		Gen:     gen,
		Empty:   empty,
		Imports: imports,
	}
}

// Fix removes parent BUILD rules that were superseded by per-spec test targets.
func (u *uitestLang) Fix(c *config.Config, f *rule.File) {
	if strings.HasSuffix(f.Path, parentBuildPath+"/BUILD.bazel") {
		// Clean up old rules from parent BUILD during migration
		for _, r := range f.Rules {
			if r.Kind() == "go_test" && r.Name() == "ui-test" {
				r.Delete()
			}
			if r.Kind() == "ui_spec_tests" {
				r.Delete()
			}
			// Remove ui_spec_test rules that were previously in the parent
			if r.Kind() == uiSpecTestKind {
				r.Delete()
			}
			// Remove test_suite that was previously in the parent
			if r.Kind() == testSuiteKind && r.Name() == "ui-test" {
				r.Delete()
			}
		}
	}
}

// discoverSpecs reads a directory and returns sorted .spec.ts file names.
func discoverSpecs(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}

	var specs []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".spec.ts") {
			specs = append(specs, e.Name())
		}
	}
	sort.Strings(specs)
	return specs
}

func (u *uitestLang) Imports(c *config.Config, r *rule.Rule, f *rule.File) []resolve.ImportSpec {
	return nil
}

func (u *uitestLang) Embeds(r *rule.Rule, from label.Label) []label.Label {
	return nil
}

func (u *uitestLang) Resolve(c *config.Config, ix *resolve.RuleIndex, rc *repo.RemoteCache, r *rule.Rule, imports any, from label.Label) {
}
