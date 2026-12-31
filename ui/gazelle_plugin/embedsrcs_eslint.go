// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package gazelle_plugin implements a Gazelle plugin that automatically generates
// js_library targets for go_library targets with HTML embedsrcs for ESLint checking.
package gazelle_plugin

import (
	"flag"
	"path/filepath"
	"strings"

	"github.com/bazel-contrib/bazel-gazelle/v2/label"
	"github.com/bazel-contrib/bazel-gazelle/v2/rule"
	"github.com/bazelbuild/bazel-gazelle/config"
	"github.com/bazelbuild/bazel-gazelle/language"
	"github.com/bazelbuild/bazel-gazelle/repo"
	"github.com/bazelbuild/bazel-gazelle/resolve"
)

const (
	languageName      = "maestro_embedsrcs_eslint"
	jsLibraryKind     = "js_library"
	jsLoad            = "@aspect_rules_js//js:defs.bzl"
	tailwindDirective = "embedsrcs_tailwind"
)

func NewLanguage() language.Language {
	return &embedsrcsLang{}
}

type embedsrcsLang struct{}

func (e *embedsrcsLang) Name() string { return languageName }

func (e *embedsrcsLang) Kinds() map[string]rule.KindInfo {
	return map[string]rule.KindInfo{
		jsLibraryKind: {},
	}
}

func (e *embedsrcsLang) Loads() []rule.LoadInfo {
	return []rule.LoadInfo{
		{
			Name:    jsLoad,
			Symbols: []string{jsLibraryKind},
		},
	}
}

func (e *embedsrcsLang) RegisterFlags(fs *flag.FlagSet, cmd string, c *config.Config) {}

func (e *embedsrcsLang) CheckFlags(fs *flag.FlagSet, c *config.Config) error {
	return nil
}

func (e *embedsrcsLang) KnownDirectives() []string {
	return []string{tailwindDirective}
}

func (e *embedsrcsLang) Configure(c *config.Config, rel string, f *rule.File) {
	if f == nil {
		return
	}
	for _, d := range f.Directives {
		if d.Key == tailwindDirective {
			c.Exts[tailwindDirective] = d.Value
		}
	}
}

func (e *embedsrcsLang) GenerateRules(args language.GenerateArgs) language.GenerateResult {
	var gen []*rule.Rule
	var imports []any

	for _, r := range args.OtherGen {
		if r.Kind() != "go_library" {
			continue
		}

		htmlFiles := getHTMLEmbedSrcs(r)
		if len(htmlFiles) == 0 {
			continue
		}

		templateFilegroup := findTemplateFilegroup(args.File, htmlFiles)
		if templateFilegroup == "" {
			templateFilegroup = "templates"
			fg := rule.NewRule("filegroup", templateFilegroup)
			fg.SetAttr("srcs", htmlFiles)
			gen = append(gen, fg)
			imports = append(imports, nil)
		}

		jsLibName := r.Name() + "_embedsrcs_eslint"
		jsLib := rule.NewRule(jsLibraryKind, jsLibName)
		jsLib.SetAttr("srcs", []string{":" + templateFilegroup})
		jsLib.SetAttr("visibility", []string{"//visibility:public"})
		tailwind := "//sdk/staticfiles:tailwind_srcs_js_library"
		if configured, ok := args.Config.Exts[tailwindDirective].(string); ok {
			tailwind = configured
		}
		jsLib.SetAttr("deps", []string{tailwind})

		gen = append(gen, jsLib)
		imports = append(imports, nil)
	}

	return language.GenerateResult{
		Gen:     gen,
		Imports: imports,
	}
}

func (e *embedsrcsLang) Fix(c *config.Config, f *rule.File) {
	for _, r := range f.Rules {
		if r.Kind() != "go_library" {
			continue
		}

		htmlFiles := getHTMLEmbedSrcs(r)
		if len(htmlFiles) == 0 {
			continue
		}

		fg := findFilegroup(f, "templates")
		if fg != nil {
			fg.SetAttr("srcs", htmlFiles)
		}
	}
}

func (e *embedsrcsLang) Imports(c *config.Config, r *rule.Rule, f *rule.File) []resolve.ImportSpec {
	return nil
}

func (e *embedsrcsLang) Embeds(r *rule.Rule, from label.Label) []label.Label {
	return nil
}

func (e *embedsrcsLang) Resolve(c *config.Config, ix *resolve.RuleIndex, rc *repo.RemoteCache, r *rule.Rule, imports any, from label.Label) {
}

func getHTMLEmbedSrcs(r *rule.Rule) []string {
	embedsrcs := r.AttrStrings("embedsrcs")
	if embedsrcs == nil {
		return nil
	}

	var htmlFiles []string
	for _, src := range embedsrcs {
		if strings.HasSuffix(src, ".html") {
			htmlFiles = append(htmlFiles, src)
		}
	}
	return htmlFiles
}

func findTemplateFilegroup(f *rule.File, htmlFiles []string) string {
	if f == nil {
		return ""
	}

	for _, r := range f.Rules {
		if r.Kind() != "filegroup" {
			continue
		}

		srcs := r.AttrStrings("srcs")
		if srcs == nil {
			continue
		}

		for _, src := range srcs {
			base := filepath.Base(src)
			for _, html := range htmlFiles {
				if base == filepath.Base(html) {
					return r.Name()
				}
			}
		}
	}

	return ""
}

func findFilegroup(f *rule.File, name string) *rule.Rule {
	for _, r := range f.Rules {
		if r.Kind() == "filegroup" && r.Name() == name {
			return r
		}
	}
	return nil
}
