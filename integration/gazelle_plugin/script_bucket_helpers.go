// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package gazelle_plugin

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/bazel-contrib/bazel-gazelle/v2/rule"
)

const (
	defaultBucketParallelArg = "-test.parallel=5"
	scriptBucketParallelArg  = "-test.parallel=10"
	testParallelArgPrefix    = "-test.parallel"
	testTimeoutArgPrefix     = "-test.timeout="
	testTimeoutGraceSec      = 10
	verboseTestArg           = "-test.v"
)

var sizeRank = map[string]int{
	"small":    1,
	"medium":   2,
	"large":    3,
	"enormous": 4,
}

var timeoutRank = map[string]int{
	"short":    1,
	"moderate": 2,
	"long":     3,
	"eternal":  4,
}

var timeoutOrder = []string{"short", "moderate", "long", "eternal"}

var k3sIntegrationTestNames = map[string]bool{
	"integration_kubernetes_exec_test":                   true,
	"integration_kubernetes_idle_blocker_reconcile_test": true,
}

func mergedArgs(tests []*bucketTest) []string {
	for _, test := range tests {
		if len(test.args) > 0 {
			return test.args
		}
	}
	return nil
}

func bucketTimeout(tests []*bucketTest) string {
	var rank int
	if len(tests) > 8 {
		rank = timeoutRank["eternal"]
	} else if len(tests) > 1 {
		rank = timeoutRank["long"]
	}
	if explicitRank := timeoutRank[maxStringAttr(tests, "timeout", timeoutRank)]; explicitRank > rank {
		rank = explicitRank
	}
	if sizeTimeoutRank := sizeRank[maxStringAttr(tests, "size", sizeRank)]; sizeTimeoutRank > rank {
		rank = sizeTimeoutRank
	}
	if rank == 0 {
		return ""
	}
	return timeoutOrder[rank-1]
}

func bucketArgs(tests []*bucketTest, timeout string, testTimeouts map[string]int) []string {
	return bucketArgsWithParallelism(tests, timeout, testTimeouts, defaultBucketParallelArg)
}

func scriptBucketArgs(tests []*bucketTest, timeout string, testTimeouts map[string]int) []string {
	return bucketArgsWithParallelism(tests, timeout, testTimeouts, scriptBucketParallelArg)
}

func bucketArgsWithParallelism(tests []*bucketTest, timeout string, testTimeouts map[string]int, parallelArg string) []string {
	args := append([]string(nil), mergedArgs(tests)...)
	if len(tests) > 1 && !hasArgPrefix(args, testParallelArgPrefix) {
		args = append(args, parallelArg)
	}
	if !hasArg(args, verboseTestArg, "-test.v=true") {
		args = append(args, verboseTestArg)
	}
	// Keep Go's timeout below Bazel's so timeout logs include active test names.
	if timeout != "" && !hasArgPrefix(args, testTimeoutArgPrefix) {
		if goTimeout := goTestTimeoutArg(timeout, testTimeouts); goTimeout != "" {
			args = append(args, goTimeout)
		}
	}
	return args
}

func goTestTimeoutArg(timeout string, testTimeouts map[string]int) string {
	seconds := testTimeouts[timeout]
	if seconds <= testTimeoutGraceSec {
		return ""
	}
	return fmt.Sprintf("%s%ds", testTimeoutArgPrefix, seconds-testTimeoutGraceSec)
}

func updateK3sIntegrationTestTimeouts(f *rule.File) {
	var testTimeouts map[string]int
	for _, r := range f.Rules {
		if r.Kind() != "go_test" || !k3sIntegrationTestNames[r.Name()] {
			continue
		}
		if testTimeouts == nil {
			testTimeouts = readBazelTestTimeouts(filepath.Dir(f.Path))
		}

		timeout := r.AttrString("timeout")
		if timeout == "" {
			rank := sizeRank[r.AttrString("size")]
			if rank == 0 {
				log.Fatalf("K3s integration test %q does not define a valid timeout or size", r.Name())
			}
			timeout = timeoutOrder[rank-1]
		}

		args := r.AttrStrings("args")
		if !hasArgPrefix(args, testTimeoutArgPrefix) {
			args = append(args, goTestTimeoutArg(timeout, testTimeouts))
			r.SetAttr("args", args)
		}
	}
}

func readBazelTestTimeouts(startDir string) map[string]int {
	bazelrc := findBazelrc(startDir)
	if bazelrc == "" {
		panic(fmt.Errorf("find .bazelrc from %q", startDir))
	}

	content, err := os.Open(bazelrc)
	if err != nil {
		panic(fmt.Errorf("open Bazel config %q: %w", bazelrc, err))
	}
	defer func() {
		if err := content.Close(); err != nil {
			panic(fmt.Errorf("close Bazel config %q: %w", bazelrc, err))
		}
	}()

	var timeouts map[string]int
	scanner := bufio.NewScanner(content)
	for scanner.Scan() {
		if parsed := parseTestTimeoutLine(scanner.Text()); parsed != nil {
			timeouts = parsed
		}
	}
	if err := scanner.Err(); err != nil {
		panic(fmt.Errorf("read Bazel config %q: %w", bazelrc, err))
	}
	if timeouts == nil {
		panic(fmt.Errorf("Bazel config %q does not define a valid --test_timeout", bazelrc))
	}
	return timeouts
}

func findBazelrc(startDir string) string {
	if startDir == "" {
		startDir = "."
	}
	for {
		candidate := filepath.Join(startDir, ".bazelrc")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		} else if !os.IsNotExist(err) {
			panic(fmt.Errorf("stat Bazel config %q: %w", candidate, err))
		}

		parent := filepath.Dir(startDir)
		if parent == startDir || startDir == "." {
			return ""
		}
		startDir = parent
	}
}

func parseTestTimeoutLine(line string) map[string]int {
	line = strings.TrimSpace(stripComment(line))
	if line == "" {
		return nil
	}

	fields := strings.Fields(line)
	if len(fields) < 2 || fields[0] != "test" {
		return nil
	}

	for i := 1; i < len(fields); i++ {
		field := fields[i]
		if strings.HasPrefix(field, "--test_timeout=") {
			return parseTestTimeoutValue(strings.TrimPrefix(field, "--test_timeout="))
		}
		if field == "--test_timeout" && i+1 < len(fields) {
			return parseTestTimeoutValue(fields[i+1])
		}
	}
	return nil
}

func stripComment(line string) string {
	if comment := strings.Index(line, "#"); comment >= 0 {
		return line[:comment]
	}
	return line
}

func parseTestTimeoutValue(value string) map[string]int {
	parts := strings.Split(value, ",")
	if len(parts) != 1 && len(parts) != len(timeoutOrder) {
		return nil
	}

	if len(parts) == 1 {
		seconds, err := strconv.Atoi(parts[0])
		if err != nil {
			return nil
		}
		return mapAllTimeouts(seconds)
	}

	timeouts := make(map[string]int, len(timeoutOrder))
	for i, part := range parts {
		seconds, err := strconv.Atoi(part)
		if err != nil {
			return nil
		}
		timeouts[timeoutOrder[i]] = seconds
	}
	return timeouts
}

func mapAllTimeouts(seconds int) map[string]int {
	timeouts := make(map[string]int, len(timeoutOrder))
	for _, timeout := range timeoutOrder {
		timeouts[timeout] = seconds
	}
	return timeouts
}

func hasArg(args []string, matches ...string) bool {
	for _, arg := range args {
		for _, match := range matches {
			if arg == match {
				return true
			}
		}
	}
	return false
}

func hasArgPrefix(args []string, prefix string) bool {
	for _, arg := range args {
		if strings.HasPrefix(arg, prefix) {
			return true
		}
	}
	return false
}

func mergedTags(tests []*bucketTest) []string {
	tags := make(map[string]bool)
	var maxCPU int
	for _, test := range tests {
		for _, tag := range test.rule.AttrStrings("tags") {
			if tag == manualTag || tag == scriptBucketedTag || tag == stableIntegrationBucketedTag {
				continue
			}
			if strings.HasPrefix(tag, "cpu:") {
				cpu, err := strconv.Atoi(strings.TrimPrefix(tag, "cpu:"))
				if err == nil {
					if cpu > maxCPU {
						maxCPU = cpu
					}
					continue
				}
			}
			tags[tag] = true
		}
	}

	if maxCPU > 0 {
		tags[fmt.Sprintf("cpu:%d", maxCPU)] = true
	}
	return sortedKeys(tags)
}

func unionRuleStrings(tests []*bucketTest, attr string) []string {
	values := make(map[string]bool)
	for _, test := range tests {
		for _, value := range test.rule.AttrStrings(attr) {
			values[value] = true
		}
	}
	return sortedKeys(values)
}

func setStringListAttr(r *rule.Rule, attr string, values []string) {
	if len(values) == 0 {
		r.DelAttr(attr)
		return
	}
	r.SetAttr(attr, values)
}

func anyBoolAttr(tests []*bucketTest, attr string) bool {
	for _, test := range tests {
		if attrIsTrue(test.rule, attr) {
			return true
		}
	}
	return false
}

func attrIsTrue(r *rule.Rule, attr string) bool {
	expr := r.Attr(attr)
	if expr == nil {
		return false
	}

	value := reflect.ValueOf(expr)
	if value.Kind() == reflect.Pointer {
		value = value.Elem()
	}
	if !value.IsValid() {
		return false
	}

	token := value.FieldByName("Token")
	if token.IsValid() && token.Kind() == reflect.String {
		return token.String() == "True"
	}

	name := value.FieldByName("Name")
	return name.IsValid() && name.Kind() == reflect.String && name.String() == "True"
}

// bucketSize returns the largest member size. Bazel treats a test without a size
// as medium, so an unsized member keeps the bucket at the default medium size.
func bucketSize(tests []*bucketTest) string {
	size := maxStringAttr(tests, "size", sizeRank)
	if sizeRank[size] >= sizeRank["medium"] {
		return size
	}
	for _, test := range tests {
		if test.rule.AttrString("size") == "" {
			return ""
		}
	}
	return size
}

func maxStringAttr(tests []*bucketTest, attr string, ranks map[string]int) string {
	var maxValue string
	var maxRank int
	for _, test := range tests {
		value := test.rule.AttrString(attr)
		if value == "" {
			continue
		}
		rank := ranks[value]
		if rank > maxRank {
			maxRank = rank
			maxValue = value
		}
	}
	return maxValue
}

func sameArgs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func argsKey(args []string) string {
	return strings.Join(args, "\x00")
}

func intersects(a, b map[string]bool) bool {
	if len(a) > len(b) {
		a, b = b, a
	}
	for key := range a {
		if b[key] {
			return true
		}
	}
	return false
}

func sortedKeys(values map[string]bool) []string {
	if len(values) == 0 {
		return nil
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
