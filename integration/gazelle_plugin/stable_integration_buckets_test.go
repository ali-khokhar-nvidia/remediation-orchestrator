// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gazelle_plugin

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/bazelbuild/bazel-gazelle/rule"
	"github.com/bazelbuild/buildtools/build"
)

func TestUpdateStableIntegrationBucketRules(t *testing.T) {
	dir := t.TempDir()
	writeTestBazelrc(t, dir)
	buildPath := filepath.Join(dir, integrationBuildPath)
	if err := os.MkdirAll(filepath.Dir(buildPath), 0o755); err != nil {
		t.Fatal(err)
	}
	f := rule.EmptyFile(buildPath, "integration")

	groupedNames := collidingStableTestNames(t, 2)
	first := addTestRule(t, f, groupedNames[0], "candidate_a_test.go", "CandidateA")
	second := addTestRule(t, f, groupedNames[1], "candidate_b_test.go", "CandidateB")
	first.SetAttr("tags", []string{"cpu:2"})
	second.SetAttr("tags", []string{"cpu:2"})

	manual := addTestRule(t, f, "integration_manual_test", "manual_test.go", "Manual")
	manual.SetAttr("tags", []string{manualTag})
	flaky := addTestRule(t, f, "integration_flaky_test", "flaky_test.go", "Flaky")
	flaky.SetAttr("flaky", true)
	addTestRule(t, f, "script_regular_test", "script_test.go", "Script")
	addTestRule(t, f, "integration_mcs_test", "mcs_test.go", "MCS")
	custom := addTestRule(t, f, "integration_custom_test", "custom_test.go", "Custom")
	custom.SetAttr("shard_count", 2)
	enormous := addTestRule(t, f, "integration_enormous_test", "enormous_test.go", "Enormous")
	enormous.SetAttr("size", "enormous")

	mcsSuite := rule.NewRule("test_suite", mcsSuiteName)
	mcsSuite.SetAttr("tests", []string{":integration_mcs_test"})
	mcsSuite.Insert(f)

	updateStableIntegrationBucketRules(f)

	buckets := stableIntegrationBucketRules(f)
	if len(buckets) != 1 {
		t.Fatalf("got %d stable integration buckets, want 1", len(buckets))
	}
	bucket := buckets[0]
	if got, want := bucket.AttrStrings("srcs"), []string{"candidate_a_test.go", "candidate_b_test.go"}; !sameArgs(got, want) {
		t.Fatalf("bucket srcs = %v, want %v", got, want)
	}
	if bucket.Attr("shard_count") == nil {
		t.Fatal("bucket does not set shard_count")
	}
	if hasTag(bucket, manualTag) || hasTag(bucket, stableIntegrationBucketedTag) {
		t.Fatalf("bucket tags = %v, want neither generated marker", bucket.AttrStrings("tags"))
	}

	for _, r := range []*rule.Rule{first, second} {
		if !hasTag(r, manualTag) || !hasTag(r, stableIntegrationBucketedTag) {
			t.Fatalf("grouped test %q tags = %v", r.Name(), r.AttrStrings("tags"))
		}
	}
	for _, name := range []string{"integration_flaky_test", "script_regular_test", "integration_mcs_test", "integration_custom_test", "integration_enormous_test"} {
		r := findRule(f, "go_test", name)
		if hasTag(r, stableIntegrationBucketedTag) || hasTag(r, manualTag) {
			t.Fatalf("excluded test %q tags = %v", name, r.AttrStrings("tags"))
		}
	}
	if !hasTag(manual, manualTag) || hasTag(manual, stableIntegrationBucketedTag) {
		t.Fatalf("manual test tags = %v", manual.AttrStrings("tags"))
	}

	suite := findRule(f, "test_suite", stableIntegrationBucketSuite)
	if suite == nil {
		t.Fatal("stable integration bucket suite was not generated")
	}
	if got, want := suite.AttrStrings("tests"), []string{":" + bucket.Name()}; !sameArgs(got, want) {
		t.Fatalf("suite tests = %v, want %v", got, want)
	}

	updateStableIntegrationBucketRules(f)
	if got := len(stableIntegrationBucketRules(f)); got != 1 {
		t.Fatalf("second update produced %d buckets, want 1", got)
	}
}

func TestBuildStableIntegrationBucketsLeavesConflictingSingletonActive(t *testing.T) {
	dir := t.TempDir()
	writeTestBazelrc(t, dir)
	buildPath := filepath.Join(dir, integrationBuildPath)
	if err := os.MkdirAll(filepath.Dir(buildPath), 0o755); err != nil {
		t.Fatal(err)
	}
	f := rule.EmptyFile(buildPath, "integration")

	names := collidingStableTestNames(t, 3)
	first := addTestRule(t, f, names[0], "first_test.go", "Duplicate")
	second := addTestRule(t, f, names[1], "second_test.go", "Duplicate")
	third := addTestRule(t, f, names[2], "third_test.go", "Unique")

	updateStableIntegrationBucketRules(f)

	buckets := stableIntegrationBucketRules(f)
	if len(buckets) != 1 {
		t.Fatalf("got %d buckets, want one compatible bucket and one singleton", len(buckets))
	}
	grouped := map[string]bool{}
	for _, src := range buckets[0].AttrStrings("srcs") {
		grouped[src] = true
	}
	if !grouped["third_test.go"] {
		t.Fatalf("compatible source was not grouped: %v", grouped)
	}

	groupedRules := 0
	for _, r := range []*rule.Rule{first, second, third} {
		if hasTag(r, stableIntegrationBucketedTag) {
			groupedRules++
		} else if hasTag(r, manualTag) {
			t.Fatalf("singleton test %q was marked manual", r.Name())
		}
	}
	if groupedRules != 2 {
		t.Fatalf("grouped %d rules, want 2", groupedRules)
	}
}

func TestBucketTimeoutPreservesSizeTimeout(t *testing.T) {
	tests := []*bucketTest{
		{rule: rule.NewRule("go_test", "regular_test")},
		{rule: rule.NewRule("go_test", "enormous_test")},
	}
	tests[0].rule.SetAttr("timeout", "long")
	tests[1].rule.SetAttr("size", "enormous")

	if got, want := bucketTimeout(tests), "eternal"; got != want {
		t.Fatalf("bucketTimeout() = %q, want %q", got, want)
	}

	tests[0].rule.DelAttr("timeout")
	tests[0].rule.SetAttr("size", "small")
	tests[1].rule.SetAttr("size", "small")
	if got, want := bucketTimeout(tests), "long"; got != want {
		t.Fatalf("bucketTimeout() = %q, want %q", got, want)
	}
}

func TestStableIntegrationBucketSizeCountsUnsizedTestsAsMedium(t *testing.T) {
	small := rule.NewRule("go_test", "small_test")
	small.SetAttr("size", "small")
	otherSmall := rule.NewRule("go_test", "other_small_test")
	otherSmall.SetAttr("size", "small")

	cases := []struct {
		name  string
		other *rule.Rule
		want  string
	}{
		// Bazel treats a test without a size as medium, which outranks small.
		{name: "unsized member", other: rule.NewRule("go_test", "unsized_test"), want: ""},
		{name: "all small", other: otherSmall, want: "small"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bucket := &testBucket{tests: []*bucketTest{
				{name: small.Name(), rule: small},
				{name: tc.other.Name(), rule: tc.other},
			}}
			f := rule.EmptyFile(integrationBuildPath, "integration")
			upsertStableIntegrationBucketRule(f, "stable_integration_bucket_01_01_test", bucket, mapAllTimeouts(3600))

			if got := findRule(f, "go_test", "stable_integration_bucket_01_01_test").AttrString("size"); got != tc.want {
				t.Fatalf("size = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseTopLevelSymbolsPanicsOnInvalidSource(t *testing.T) {
	dir := t.TempDir()
	invalidSource := filepath.Join(dir, "invalid.go")
	if err := os.WriteFile(invalidSource, []byte("package integration\nfunc"), 0o644); err != nil {
		t.Fatal(err)
	}

	sources := []struct {
		name string
		path string
	}{
		{name: "missing", path: filepath.Join(dir, "missing.go")},
		{name: "invalid", path: invalidSource},
	}

	for _, source := range sources {
		t.Run(source.name, func(t *testing.T) {
			assertPanics(t, func() {
				parseTopLevelSymbols(source.path)
			})
		})
	}
}

func TestReadBazelTestTimeoutsPanicsWithoutConfig(t *testing.T) {
	assertPanics(t, func() {
		readBazelTestTimeouts(t.TempDir())
	})
}

func TestScriptBucketedTagTracksFlakyState(t *testing.T) {
	r := rule.NewRule("go_test", "script_example_test")
	r.SetAttr("srcs", []string{"script_example_test.go"})

	updateIndividualScriptTestTags(r)
	if !hasTag(r, manualTag) || !hasTag(r, scriptBucketedTag) {
		t.Fatalf("stable script tags = %v", r.AttrStrings("tags"))
	}

	r.SetAttr("flaky", true)
	updateIndividualScriptTestTags(r)
	if hasTag(r, manualTag) || hasTag(r, scriptBucketedTag) {
		t.Fatalf("flaky script tags = %v", r.AttrStrings("tags"))
	}
}

func TestScriptBucketsRunOneShardPerTestFile(t *testing.T) {
	dir := t.TempDir()
	writeTestBazelrc(t, dir)
	buildPath := filepath.Join(dir, integrationBuildPath)
	if err := os.MkdirAll(filepath.Dir(buildPath), 0o755); err != nil {
		t.Fatal(err)
	}
	f := rule.EmptyFile(buildPath, "integration")
	for i := range maxBucketSourceFiles + 3 {
		addTestRule(t, f, fmt.Sprintf("script_%02d_test", i), fmt.Sprintf("script_%02d_test.go", i), fmt.Sprintf("Script%02d", i))
	}

	updateScriptBucketRules(f)

	for i, want := range []string{"10", "3"} {
		name := fmt.Sprintf("%s%d_test", scriptBucketPrefix, i+1)
		bucket := findRule(f, "go_test", name)
		if bucket == nil {
			t.Fatalf("%s was not generated", name)
		}
		shards, ok := bucket.Attr("shard_count").(*build.LiteralExpr)
		if !ok {
			t.Fatalf("%s does not set shard_count", name)
		}
		if shards.Token != want {
			t.Errorf("%s shard_count = %s, want %s", name, shards.Token, want)
		}
	}
}

func TestScriptBucketArgsUseHigherParallelism(t *testing.T) {
	tests := []*bucketTest{
		{rule: rule.NewRule("go_test", "first_test")},
		{rule: rule.NewRule("go_test", "second_test")},
	}

	if args := scriptBucketArgs(tests, "", nil); !hasArg(args, scriptBucketParallelArg) {
		t.Fatalf("script bucket args = %v, want %q", args, scriptBucketParallelArg)
	}
	if args := bucketArgs(tests, "", nil); !hasArg(args, defaultBucketParallelArg) {
		t.Fatalf("stable bucket args = %v, want %q", args, defaultBucketParallelArg)
	}
}

func TestUpdateK3sIntegrationTestTimeouts(t *testing.T) {
	dir := t.TempDir()
	writeTestBazelrc(t, dir)
	buildPath := filepath.Join(dir, integrationBuildPath)
	if err := os.MkdirAll(filepath.Dir(buildPath), 0o755); err != nil {
		t.Fatal(err)
	}
	f := rule.EmptyFile(buildPath, "integration")

	for name := range k3sIntegrationTestNames {
		r := rule.NewRule("go_test", name)
		r.SetAttr("size", "large")
		r.Insert(f)
	}

	updateK3sIntegrationTestTimeouts(f)

	for name := range k3sIntegrationTestNames {
		r := findRule(f, "go_test", name)
		if got, want := r.AttrStrings("args"), []string{"-test.timeout=170s"}; !sameArgs(got, want) {
			t.Fatalf("%s args = %v, want %v", name, got, want)
		}
	}
}

func collidingStableTestNames(t *testing.T, count int) []string {
	t.Helper()
	cohorts := make(map[int][]string)
	for i := 0; i < 10_000; i++ {
		name := fmt.Sprintf("integration_candidate_%d_test", i)
		cohort := stableIntegrationCohort(name)
		cohorts[cohort] = append(cohorts[cohort], name)
		if len(cohorts[cohort]) == count {
			return cohorts[cohort]
		}
	}
	t.Fatalf("could not find %d colliding test names", count)
	return nil
}

func addTestRule(t *testing.T, f *rule.File, name, src, symbol string) *rule.Rule {
	t.Helper()
	content := fmt.Sprintf("package integration\n\nfunc %s() {}\n", symbol)
	if err := os.WriteFile(filepath.Join(filepath.Dir(f.Path), src), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	r := rule.NewRule("go_test", name)
	r.SetAttr("srcs", []string{src})
	r.SetAttr("embed", []string{":integration"})
	r.Insert(f)
	return r
}

func writeTestBazelrc(t *testing.T, dir string) {
	t.Helper()
	content := []byte("test --test_timeout=30,60,180,430\n")
	if err := os.WriteFile(filepath.Join(dir, ".bazelrc"), content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func assertPanics(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("function did not panic")
		}
	}()
	f()
}

func stableIntegrationBucketRules(f *rule.File) []*rule.Rule {
	var buckets []*rule.Rule
	for _, r := range f.Rules {
		if isStableIntegrationBucketTest(r) {
			buckets = append(buckets, r)
		}
	}
	return buckets
}
