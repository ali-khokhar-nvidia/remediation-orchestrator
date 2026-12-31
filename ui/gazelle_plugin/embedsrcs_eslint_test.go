// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gazelle_plugin

import (
	"testing"

	"github.com/bazel-contrib/bazel-gazelle/v2/rule"
	"github.com/bazelbuild/bazel-gazelle/config"
	"github.com/bazelbuild/bazel-gazelle/language"
)

func TestTailwindDependency(t *testing.T) {
	for _, tc := range []struct {
		name, configured, want string
	}{
		{name: "local", want: "//sdk/staticfiles:tailwind_srcs_js_library"},
		{name: "external", configured: "@runtime//sdk/staticfiles:tailwind_srcs_js_library", want: "@runtime//sdk/staticfiles:tailwind_srcs_js_library"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config.New()
			e := &embedsrcsLang{}
			if tc.configured != "" {
				e.Configure(c, "", &rule.File{Directives: []rule.Directive{{Key: tailwindDirective, Value: tc.configured}}})
			}
			lib := rule.NewRule("go_library", "example")
			lib.SetAttr("embedsrcs", []string{"templates/page.html"})
			result := e.GenerateRules(language.GenerateArgs{Config: c, OtherGen: []*rule.Rule{lib}})
			for _, generated := range result.Gen {
				if generated.Kind() == jsLibraryKind {
					deps := generated.AttrStrings("deps")
					if len(deps) != 1 || deps[0] != tc.want {
						t.Fatalf("deps = %v, want [%s]", deps, tc.want)
					}
					return
				}
			}
			t.Fatal("missing template lint target")
		})
	}
}
