// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gazelle_plugin

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/bazelbuild/bazel-gazelle/rule"
)

const (
	integrationBuildPath = "integration/BUILD.bazel"
	manualTag            = "manual"
	maxBucketSourceFiles = 10
	scriptBucketedTag    = "script-integration-bucketed"
	scriptBucketPrefix   = "script_integration_bucket_"
	scriptBucketSuite    = "script_integration_buckets"
)

type bucketTest struct {
	name     string
	rule     *rule.Rule
	srcs     []string
	args     []string
	conflict map[string]bool
}

type testBucket struct {
	tests   []*bucketTest
	srcs    map[string]bool
	symbols map[string]bool
	argsKey string
}

func isIntegrationBuildFile(f *rule.File) bool {
	return f.Pkg == "integration"
}

func isIndividualScriptTest(r *rule.Rule) bool {
	return r.Kind() == "go_test" &&
		strings.HasPrefix(r.Name(), "script_") &&
		!isScriptBucketTest(r)
}

func isScriptBucketTest(r *rule.Rule) bool {
	return r.Kind() == "go_test" && strings.HasPrefix(r.Name(), scriptBucketPrefix)
}

func updateIndividualScriptTestTags(r *rule.Rule) {
	if !isIndividualScriptTest(r) {
		return
	}
	if attrIsTrue(r, "flaky") {
		removeTag(r, manualTag)
		removeTag(r, scriptBucketedTag)
		return
	}
	addTag(r, manualTag)
	addTag(r, scriptBucketedTag)
}

func updateScriptBucketRules(f *rule.File) {
	tests, symbolsBySource := collectScriptTests(f)
	if len(tests) == 0 {
		deleteScriptBucketRules(f, 0)
		return
	}

	testTimeouts := readBazelTestTimeouts(filepath.Dir(f.Path))
	buckets := buildTestBuckets(tests, symbolsBySource)
	bucketNames := make([]string, 0, len(buckets))
	for i, bucket := range buckets {
		name := fmt.Sprintf("%s%d_test", scriptBucketPrefix, i+1)
		bucketNames = append(bucketNames, ":"+name)
		upsertScriptBucketRule(f, name, bucket, testTimeouts)
	}

	deleteScriptBucketRules(f, len(buckets))
	upsertScriptBucketSuite(f, bucketNames)
}

func collectScriptTests(f *rule.File) ([]*bucketTest, map[string]map[string]bool) {
	var tests []*bucketTest
	for _, r := range f.Rules {
		if !isIndividualScriptTest(r) {
			continue
		}
		if attrIsTrue(r, "flaky") {
			continue
		}

		srcs := r.AttrStrings("srcs")
		if len(srcs) == 0 {
			continue
		}

		tests = append(tests, &bucketTest{
			name: r.Name(),
			rule: r,
			srcs: srcs,
			args: r.AttrStrings("args"),
		})
	}

	return prepareBucketTests(f.Path, tests)
}

func prepareBucketTests(buildPath string, tests []*bucketTest) ([]*bucketTest, map[string]map[string]bool) {
	symbolsBySource := make(map[string]map[string]bool)
	rel := filepath.Dir(buildPath)
	for _, test := range tests {
		test.conflict = make(map[string]bool)
		for _, src := range test.srcs {
			if _, ok := symbolsBySource[src]; !ok {
				symbolsBySource[src] = parseTopLevelSymbols(filepath.Join(rel, src))
			}
		}
	}

	for i, test := range tests {
		for _, other := range tests[i+1:] {
			if testsConflict(test, other, symbolsBySource) {
				test.conflict[other.name] = true
				other.conflict[test.name] = true
			}
		}
	}

	sort.SliceStable(tests, func(i, j int) bool {
		if len(tests[i].conflict) != len(tests[j].conflict) {
			return len(tests[i].conflict) > len(tests[j].conflict)
		}
		if len(tests[i].srcs) != len(tests[j].srcs) {
			return len(tests[i].srcs) > len(tests[j].srcs)
		}
		return tests[i].name < tests[j].name
	})

	return tests, symbolsBySource
}

func testsConflict(a, b *bucketTest, symbolsBySource map[string]map[string]bool) bool {
	if !sameArgs(a.args, b.args) && (len(a.args) > 0 || len(b.args) > 0) {
		return true
	}

	for _, aSrc := range a.srcs {
		for _, bSrc := range b.srcs {
			if aSrc == bSrc {
				continue
			}
			if intersects(symbolsBySource[aSrc], symbolsBySource[bSrc]) {
				return true
			}
		}
	}

	return false
}

func buildTestBuckets(tests []*bucketTest, symbolsBySource map[string]map[string]bool) []*testBucket {
	var buckets []*testBucket
	for _, test := range tests {
		placed := false
		for _, bucket := range buckets {
			if bucket.canAdd(test, symbolsBySource) {
				bucket.add(test, symbolsBySource)
				placed = true
				break
			}
		}
		if placed {
			continue
		}

		bucket := &testBucket{
			srcs:    make(map[string]bool),
			symbols: make(map[string]bool),
		}
		bucket.add(test, symbolsBySource)
		buckets = append(buckets, bucket)
	}

	return buckets
}

func (b *testBucket) canAdd(test *bucketTest, symbolsBySource map[string]map[string]bool) bool {
	if b.argsKey != "" || len(test.args) > 0 {
		if b.argsKey != argsKey(test.args) {
			return false
		}
	}

	for _, existing := range b.tests {
		if existing.conflict[test.name] {
			return false
		}
	}

	newSrcs := 0
	for _, src := range test.srcs {
		if b.srcs[src] {
			continue
		}
		newSrcs++
		if intersects(b.symbols, symbolsBySource[src]) {
			return false
		}
	}
	return len(b.srcs)+newSrcs <= maxBucketSourceFiles
}

func (b *testBucket) add(test *bucketTest, symbolsBySource map[string]map[string]bool) {
	if len(b.tests) == 0 {
		b.argsKey = argsKey(test.args)
	}
	b.tests = append(b.tests, test)

	for _, src := range test.srcs {
		if b.srcs[src] {
			continue
		}
		b.srcs[src] = true
		for symbol := range symbolsBySource[src] {
			b.symbols[symbol] = true
		}
	}
}

func upsertScriptBucketRule(f *rule.File, name string, bucket *testBucket, testTimeouts map[string]int) {
	r := findRule(f, "go_test", name)
	if r == nil {
		r = rule.NewRule("go_test", name)
		r.Insert(f)
	}

	r.SetAttr("srcs", sortedKeys(bucket.srcs))
	setStringListAttr(r, "data", unionRuleStrings(bucket.tests, "data"))
	setStringListAttr(r, "embed", unionRuleStrings(bucket.tests, "embed"))
	setStringListAttr(r, "deps", unionRuleStrings(bucket.tests, "deps"))
	setStringListAttr(r, "embedsrcs", unionRuleStrings(bucket.tests, "embedsrcs"))
	timeout := bucketTimeout(bucket.tests)
	setStringListAttr(r, "args", scriptBucketArgs(bucket.tests, timeout, testTimeouts))
	setStringListAttr(r, "tags", mergedTags(bucket.tests))
	r.SetAttr("shard_count", len(bucket.tests))

	if timeout != "" {
		r.SetAttr("timeout", timeout)
	} else {
		r.DelAttr("timeout")
	}

	if flaky := anyBoolAttr(bucket.tests, "flaky"); flaky {
		r.SetAttr("flaky", true)
	} else {
		r.DelAttr("flaky")
	}

	if size := bucketSize(bucket.tests); size != "" {
		r.SetAttr("size", size)
	} else {
		r.DelAttr("size")
	}
}

func upsertScriptBucketSuite(f *rule.File, tests []string) {
	r := findRule(f, "test_suite", scriptBucketSuite)
	if r == nil {
		r = rule.NewRule("test_suite", scriptBucketSuite)
		r.Insert(f)
	}
	r.SetAttr("tests", tests)
	r.SetAttr("tags", []string{manualTag})
}

func updateScriptOnlySuites(f *rule.File) {
	for _, r := range f.Rules {
		if r.Kind() != "test_suite" || r.Name() == scriptBucketSuite {
			continue
		}
		tests := r.AttrStrings("tests")
		if len(tests) == 0 {
			continue
		}
		if allScriptTestLabels(tests) {
			addTag(r, manualTag)
		}
	}
}

func allScriptTestLabels(labels []string) bool {
	for _, label := range labels {
		name := strings.TrimPrefix(label, ":")
		if !strings.HasPrefix(name, "script_") || strings.HasPrefix(name, scriptBucketPrefix) {
			return false
		}
	}
	return true
}

func deleteScriptBucketRules(f *rule.File, bucketCount int) {
	for _, r := range f.Rules {
		if isScriptBucketTest(r) {
			number, ok := bucketNumber(r.Name())
			if !ok || number > bucketCount {
				r.Delete()
			}
		}
		if r.Kind() == "test_suite" && r.Name() == scriptBucketSuite && bucketCount == 0 {
			r.Delete()
		}
	}
}

func bucketNumber(name string) (int, bool) {
	suffix := strings.TrimPrefix(name, scriptBucketPrefix)
	suffix = strings.TrimSuffix(suffix, "_test")
	n, err := strconv.Atoi(suffix)
	return n, err == nil
}

func findRule(f *rule.File, kind, name string) *rule.Rule {
	for _, r := range f.Rules {
		if r.Kind() == kind && r.Name() == name {
			return r
		}
	}
	return nil
}

func addTag(r *rule.Rule, tag string) {
	tags := r.AttrStrings("tags")
	for _, existing := range tags {
		if existing == tag {
			return
		}
	}
	tags = append(tags, tag)
	sort.Strings(tags)
	r.SetAttr("tags", tags)
}

func removeTag(r *rule.Rule, tag string) {
	var tags []string
	for _, existing := range r.AttrStrings("tags") {
		if existing != tag {
			tags = append(tags, existing)
		}
	}
	if len(tags) == 0 {
		r.DelAttr("tags")
		return
	}
	r.SetAttr("tags", tags)
}

func parseTopLevelSymbols(filePath string) map[string]bool {
	content, err := os.ReadFile(filePath)
	if err != nil {
		panic(fmt.Errorf("read Go source %q: %w", filePath, err))
	}

	node, err := parser.ParseFile(token.NewFileSet(), filePath, content, parser.SkipObjectResolution)
	if err != nil {
		panic(fmt.Errorf("parse Go source %q: %w", filePath, err))
	}

	symbols := make(map[string]bool)
	for _, decl := range node.Decls {
		switch decl := decl.(type) {
		case *ast.FuncDecl:
			if decl.Recv == nil && decl.Name.Name != "init" {
				symbols[decl.Name.Name] = true
			}
		case *ast.GenDecl:
			if decl.Tok != token.CONST && decl.Tok != token.TYPE && decl.Tok != token.VAR {
				continue
			}
			for _, spec := range decl.Specs {
				switch spec := spec.(type) {
				case *ast.TypeSpec:
					addSymbol(symbols, spec.Name.Name)
				case *ast.ValueSpec:
					for _, name := range spec.Names {
						addSymbol(symbols, name.Name)
					}
				}
			}
		}
	}

	return symbols
}

func addSymbol(symbols map[string]bool, name string) {
	if name != "_" {
		symbols[name] = true
	}
}
