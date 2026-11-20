// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gazelle_plugin

import (
	"fmt"
	"hash/fnv"
	"path/filepath"
	"strings"

	"github.com/bazelbuild/bazel-gazelle/rule"
)

const (
	mcsSuiteName                  = "mcs_ci"
	stableIntegrationBucketCount  = 12
	stableIntegrationBucketPrefix = "stable_integration_bucket_"
	stableIntegrationBucketSuite  = "stable_integration_buckets"
	stableIntegrationBucketedTag  = "stable-integration-bucketed"
)

var stableIntegrationBucketAttrs = map[string]bool{
	"args":      true,
	"data":      true,
	"deps":      true,
	"embed":     true,
	"embedsrcs": true,
	"flaky":     true,
	"name":      true,
	"size":      true,
	"srcs":      true,
	"tags":      true,
	"timeout":   true,
}

type namedTestBucket struct {
	name   string
	bucket *testBucket
}

func updateStableIntegrationBucketRules(f *rule.File) {
	tests, symbolsBySource := collectStableIntegrationTests(f)
	buckets := buildStableIntegrationBuckets(tests, symbolsBySource)
	testTimeouts := readBazelTestTimeouts(filepath.Dir(f.Path))

	groupedTests := make(map[string]bool)
	bucketNames := make([]string, 0, len(buckets))
	for _, namedBucket := range buckets {
		bucketNames = append(bucketNames, ":"+namedBucket.name)
		upsertStableIntegrationBucketRule(f, namedBucket.name, namedBucket.bucket, testTimeouts)
		for _, test := range namedBucket.bucket.tests {
			groupedTests[test.name] = true
		}
	}

	updateStableIntegrationTestTags(f, groupedTests)
	deleteStaleStableIntegrationBuckets(f, buckets)
	upsertStableIntegrationBucketSuite(f, bucketNames)
}

func collectStableIntegrationTests(f *rule.File) ([]*bucketTest, map[string]map[string]bool) {
	mcsTests := suiteTestNames(f, mcsSuiteName)
	var tests []*bucketTest
	for _, r := range f.Rules {
		if !isStableIntegrationTest(r, mcsTests) {
			continue
		}
		if hasTag(r, manualTag) && !hasTag(r, stableIntegrationBucketedTag) {
			continue
		}

		tests = append(tests, &bucketTest{
			name: r.Name(),
			rule: r,
			srcs: r.AttrStrings("srcs"),
			args: r.AttrStrings("args"),
		})
	}

	return prepareBucketTests(f.Path, tests)
}

func isStableIntegrationTest(r *rule.Rule, mcsTests map[string]bool) bool {
	if r.Kind() != "go_test" || strings.HasPrefix(r.Name(), "script_") || isStableIntegrationBucketTest(r) {
		return false
	}
	if attrIsTrue(r, "flaky") || r.AttrString("size") == "enormous" || mcsTests[r.Name()] || len(r.AttrStrings("srcs")) == 0 {
		return false
	}
	for _, attr := range r.AttrKeys() {
		if !stableIntegrationBucketAttrs[attr] {
			return false
		}
	}
	return true
}

func isStableIntegrationBucketTest(r *rule.Rule) bool {
	return r.Kind() == "go_test" && strings.HasPrefix(r.Name(), stableIntegrationBucketPrefix)
}

func suiteTestNames(f *rule.File, suiteName string) map[string]bool {
	names := make(map[string]bool)
	suite := findRule(f, "test_suite", suiteName)
	if suite == nil {
		return names
	}
	for _, test := range suite.AttrStrings("tests") {
		if colon := strings.LastIndex(test, ":"); colon >= 0 {
			test = test[colon+1:]
		}
		names[test] = true
	}
	return names
}

func buildStableIntegrationBuckets(tests []*bucketTest, symbolsBySource map[string]map[string]bool) []namedTestBucket {
	// Fixed name-based cohorts confine membership churn to one bucket when tests are added or removed.
	cohorts := make([][]*bucketTest, stableIntegrationBucketCount)
	for _, test := range tests {
		cohort := stableIntegrationCohort(test.name)
		cohorts[cohort] = append(cohorts[cohort], test)
	}

	var buckets []namedTestBucket
	for cohort, tests := range cohorts {
		for lane, bucket := range buildTestBuckets(tests, symbolsBySource) {
			if len(bucket.tests) < 2 {
				continue
			}
			buckets = append(buckets, namedTestBucket{
				name:   fmt.Sprintf("%s%02d_%02d_test", stableIntegrationBucketPrefix, cohort+1, lane+1),
				bucket: bucket,
			})
		}
	}
	return buckets
}

func stableIntegrationCohort(name string) int {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(name))
	return int(hash.Sum32() % stableIntegrationBucketCount)
}

func upsertStableIntegrationBucketRule(f *rule.File, name string, bucket *testBucket, testTimeouts map[string]int) {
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
	setStringListAttr(r, "args", bucketArgs(bucket.tests, timeout, testTimeouts))
	setStringListAttr(r, "tags", mergedTags(bucket.tests))
	r.SetAttr("shard_count", len(bucket.tests))

	if timeout != "" {
		r.SetAttr("timeout", timeout)
	} else {
		r.DelAttr("timeout")
	}
	if size := maxStringAttr(bucket.tests, "size", sizeRank); size != "" {
		r.SetAttr("size", size)
	} else {
		r.DelAttr("size")
	}
}

func updateStableIntegrationTestTags(f *rule.File, groupedTests map[string]bool) {
	for _, r := range f.Rules {
		if r.Kind() != "go_test" || isStableIntegrationBucketTest(r) {
			continue
		}
		if groupedTests[r.Name()] {
			addTag(r, manualTag)
			addTag(r, stableIntegrationBucketedTag)
			continue
		}
		if hasTag(r, stableIntegrationBucketedTag) {
			removeTag(r, stableIntegrationBucketedTag)
			removeTag(r, manualTag)
		}
	}
}

func deleteStaleStableIntegrationBuckets(f *rule.File, buckets []namedTestBucket) {
	keep := make(map[string]bool, len(buckets))
	for _, bucket := range buckets {
		keep[bucket.name] = true
	}
	for _, r := range f.Rules {
		if isStableIntegrationBucketTest(r) && !keep[r.Name()] {
			r.Delete()
		}
	}
}

func upsertStableIntegrationBucketSuite(f *rule.File, tests []string) {
	r := findRule(f, "test_suite", stableIntegrationBucketSuite)
	if len(tests) == 0 {
		if r != nil {
			r.Delete()
		}
		return
	}
	if r == nil {
		r = rule.NewRule("test_suite", stableIntegrationBucketSuite)
		r.Insert(f)
	}
	r.SetAttr("tests", tests)
	r.SetAttr("tags", []string{manualTag})
}

func hasTag(r *rule.Rule, tag string) bool {
	for _, existing := range r.AttrStrings("tags") {
		if existing == tag {
			return true
		}
	}
	return false
}
