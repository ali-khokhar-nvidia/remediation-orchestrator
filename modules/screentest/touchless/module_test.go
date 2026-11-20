// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the package boundary: primitive registration and assembly
package touchless

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// a type carrying Attrs() but absent from StarTypes() compiles cleanly and
// fails at runtime when the engine first touches it; this list is the test's
// half of the pin — a new result type is added here and in StarTypes, and
// forgetting either fails loudly
func TestStarTypesRegisterEveryAttrsImplementor(t *testing.T) {
	implementors := []scriptrt.HasAttrs{
		&pipelineSpec{},
		&DiscoverResult{},
		&ReconcileResult{},
		&SelectResult{},
		&ConditionSet{},
		&PhaseOutcome{},
		&TickContext{},
		&FlushResult{},
		&PipelineRunResult{},
	}

	registered := map[reflect.Type]bool{}
	for _, starType := range New(Deps{}).StarTypes() {
		typed, ok := starType.(interface{ ReflectType() reflect.Type })
		if !ok {
			t.Fatalf("registered star type %v exposes no reflect type to pin against", starType)
		}
		registered[typed.ReflectType()] = true
	}

	if len(registered) != len(implementors) {
		t.Errorf("StarTypes registers %d types, this test knows %d Attrs() implementors; update whichever is stale", len(registered), len(implementors))
	}
	for _, implementor := range implementors {
		typ := reflect.TypeOf(implementor).Elem()
		if !registered[typ] {
			t.Errorf("%s implements Attrs() but is not registered in StarTypes; the engine would fail at runtime on first touch", typ.Name())
		}
	}
}

// runPipelineFixture builds a one-phase spec and a cluster with one
// launchable domain, so a live tick both launches and flushes
func runPipelineFixture() (*Module, *fakeCluster) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2"}
	cluster.groups = map[string]string{"n1": "dom1", "n2": "dom1"}
	return New(cluster.deps()), cluster
}

// run_pipeline must launch and flush what a hand-sequenced tick would, so a
// script that delegates its tick to it loses nothing
func TestRunPipeline(t *testing.T) {
	module, cluster := runPipelineFixture()

	result, err := runPipelineDict(module, nil, engineRootDict(), liveScope(t), false)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) > 0 {
		t.Errorf("PhaseErrors = %v, want none against a healthy world", result.PhaseErrors)
	}
	if result.Flush == nil {
		t.Fatalf("Flush is nil, want a live tick's flush outcome")
	}

	launched := false
	for _, call := range cluster.calls {
		if call == "launch:n1,n2:st/snst" {
			launched = true
		}
	}
	if !launched {
		t.Errorf("calls = %v, want the ready domain launched", cluster.calls)
	}
}

// TestRunPipelineDryRun pins the dry-run contract: begin_tick mints no run
// id and plans without recording, so a dry run_pipeline call launches
// nothing and its flush is the empty result flush_notifications returns for
// a dry tick, not a skipped call
func TestRunPipelineDryRun(t *testing.T) {
	module, cluster := runPipelineFixture()

	result, err := runPipelineDict(module, nil, engineRootDict(), liveScope(t), true)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if result.Flush == nil {
		t.Fatalf("Flush = nil, want the dry tick's empty flush result")
	}
	if len(result.Flush.Raised) != 0 || len(result.Flush.Cleared) != 0 {
		t.Errorf("Flush = %+v, want zero raised and cleared on a dry tick", result.Flush)
	}
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "launch:") {
			t.Errorf("calls = %v, want no launch on a dry tick", cluster.calls)
		}
	}
}

// TestRunPipelineExecuteErrorLandsInPhaseErrorsAndStillFlushes pins run_pipeline's
// own contract for an effect failure: it travels as result data on the
// phase it hit, and the tick's flush — everything the healthy phases before
// it already earned — still runs rather than aborting on the error
func TestRunPipelineExecuteErrorLandsInPhaseErrorsAndStillFlushes(t *testing.T) {
	module, cluster := runPipelineFixture()
	cluster.launchErr = errBoom

	result, err := runPipelineDict(module, nil, engineRootDict(), liveScope(t), false)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) == 0 {
		t.Fatalf("PhaseErrors is empty, want the launch failure recorded against its phase")
	}
	if result.Flush == nil {
		t.Errorf("Flush is nil, want the tick's flush to still run past the effect error")
	}
}

// TestRunPipelineDiscoverErrorFailsTheTick pins the opposite shape: a
// discover-time read failure is an outage, not a plannable outcome, so it
// must fail the whole tick rather than travel as phase-scoped result data
func TestRunPipelineDiscoverErrorFailsTheTick(t *testing.T) {
	module, cluster := runPipelineFixture()
	cluster.classifyErr = errBoom

	result, err := runPipelineDict(module, nil, engineRootDict(), liveScope(t), false)
	if err == nil {
		t.Fatalf("runPipeline = %+v, want the discover read error returned", result)
	}
}

// TestRunPipelinePerTestTagsReachLaunchNotEvidenceReads pins that a per-test
// tag rides the launch as plan content; evidence reads take no tags at all,
// since a read filtered by one would narrow evidence out from under the very
// launch that carries it
func TestRunPipelinePerTestTagsReachLaunchNotEvidenceReads(t *testing.T) {
	module, cluster := runPipelineFixture()

	raw := engineRootDict()
	raw["suites"] = map[string]any{
		"snst": map[string]any{"script_name": "st", "workflow_name": "snst", "tags": []any{"per_test_tag"}},
	}

	if _, err := runPipelineDict(module, nil, raw, liveScope(t), false); err != nil {
		t.Fatalf("runPipeline: %v", err)
	}

	if len(cluster.launchTags) != 1 || !slices.Contains(cluster.launchTags[0], "per_test_tag") {
		t.Errorf("launch tags = %v, want the suite test's own tag included", cluster.launchTags)
	}
}
