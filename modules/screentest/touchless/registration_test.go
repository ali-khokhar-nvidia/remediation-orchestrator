// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// registrationScript ticks the smoke spec, and the same spec named other
// than the live pipeline's catalog tag
const registrationScript = scopeScript + `
def run_misnamed():
    touchless.run_pipeline(dict(SPEC, name = "e2e_touchless_spec_pipeline"))

def tick_named_touchless():
    touchless.begin_tick(touchless.resolve_spec(dict(SPEC, name = "touchless")))

def run_named_touchless():
    touchless.run_pipeline(dict(SPEC, name = "touchless"))
`

// runLiveEntry runs entry as the live pipeline's registered workflow
func runLiveEntry(t *testing.T, cluster *fakeCluster, entry string) error {
	t.Helper()
	return runLiveEntryIn(t, (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment(), cluster, entry)
}

// runLiveEntryIn is runLiveEntry in an environment the caller prepared
func runLiveEntryIn(t *testing.T, env *testsuite.TestWorkflowEnvironment, cluster *fakeCluster, entry string) error {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", New(cluster.deps()))))
	live := pipeline.TouchlessPipelineScope()
	return runScriptEntrypointIn(env, rt, registrationScript, entry, func(ctx workflow.Context) workflow.Context {
		return runningWorkflowCtx(ctx, live.ScriptName, live.EntrypointName)
	})
}

// a live tick records its pipeline and spec before any other effect, from
// either primitive that opens a tick
func TestLiveTickRegistersItsPipelineFirst(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"tick_one", "run_live"} {
		entry := entry
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			if err := runLiveEntry(t, cluster, entry); err != nil {
				t.Fatal(err)
			}
			if len(cluster.calls) == 0 || cluster.calls[0] != "register_pipeline" {
				t.Fatalf("calls = %v, want register_pipeline first", cluster.calls)
			}
			if len(cluster.registered) != 1 {
				t.Fatalf("registered = %+v, want one registration", cluster.registered)
			}
			got := cluster.registered[0]
			// the registered name is the tag the tick's runs carry
			if got.Scope != pipeline.TouchlessPipelineScope() || got.ScriptID != testScriptID || got.Name != pipeline.E2ETouchlessPipelineTag {
				t.Errorf("registered %s/%s script %s name %q, want the live workflow, the running script version, and the spec's name %q",
					got.Scope.ScriptName, got.Scope.EntrypointName, got.ScriptID, got.Name, pipeline.E2ETouchlessPipelineTag)
			}
			var raw map[string]any
			if err := json.Unmarshal(got.Spec, &raw); err != nil || raw["name"] != pipeline.E2ETouchlessPipelineTag {
				t.Fatalf("spec = %s (%v), want the raw spec dict", got.Spec, err)
			}
		})
	}
}

// a dry tick records nothing, so it writes no registry row of its own
func TestDryTickRegistersNothing(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"open_tick", "run_dry"} {
		entry := entry
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			if err := runLiveEntry(t, cluster, entry); err != nil {
				t.Fatal(err)
			}
			if len(cluster.registered) != 0 || slices.Contains(cluster.calls, "register_pipeline") || len(cluster.runScopes) != 0 {
				t.Errorf("registered %+v, runs minted %v; want neither from a dry tick", cluster.registered, cluster.runScopes)
			}
		})
	}
}

// a refused registration, a taken name or a database fault alike, stops
// the tick before any other effect
func TestRegistrationFailureFailsTheTick(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"tick_one", "run_live"} {
		entry := entry
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			cluster.registerErr = errors.New(`pipeline name "e2e_touchless_pipeline" is already registered by other.star/run; rename one`)
			err := runLiveEntry(t, cluster, entry)
			if err == nil || !strings.Contains(err.Error(), "already registered by other.star/run") {
				t.Fatalf("error = %v, want the registration failure", err)
			}
			if !slices.Equal(cluster.calls, []string{"register_pipeline"}) {
				t.Errorf("calls = %v, want nothing after the failed registration", cluster.calls)
			}
		})
	}
}

// views still select the live pipeline's runs by its catalog tag, so a
// spec named otherwise fails the tick before any effect
func TestTickRefusesASpecNameThatDiffersFromTheCatalogsTag(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	err := runLiveEntry(t, cluster, "run_misnamed")
	if err == nil || !strings.Contains(err.Error(), `spec name "e2e_touchless_spec_pipeline" differs`) {
		t.Fatalf("error = %v, want the name mismatch refused", err)
	}
	if len(cluster.calls) != 0 {
		t.Errorf("calls = %v, want no capability reached", cluster.calls)
	}
}

// a tick recorded before registration existed replays without it
func TestRegistrationIsVersionGated(t *testing.T) {
	t.Parallel()
	for name, version := range map[string]workflow.Version{"recorded before": workflow.DefaultVersion, "recorded after": 1} {
		name, version := name, version
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			module := New(cluster.deps())
			spec, err := module.resolveSpec(engineRootDict())
			if err != nil {
				t.Fatal(err)
			}
			scope := liveScope(t)
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion(pipelineRegistrationChangeID, workflow.DefaultVersion, 1).Return(version)
			wf := func(ctx workflow.Context) error {
				_, tickErr := module.beginTick(ctx, spec, scope, false)
				return tickErr
			}
			env.RegisterWorkflow(wf)
			env.ExecuteWorkflow(wf)
			if err = env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if registered := len(cluster.registered) == 1; registered != (version == 1) {
				t.Errorf("registered = %+v at version %d", cluster.registered, version)
			}
		})
	}
}

// a tick recorded before the name check replays as it ran: any name ticks
// with the catalog tag and registers nothing. A tick recorded after refuses
// a name other than the catalog tag before any effect, and registers a
// matching one. Both primitives that open a tick agree
func TestTickNameCheckIsVersionGated(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		version        workflow.Version
		entries        []string
		wantErr        string
		wantRegistered bool
	}{
		"recorded before, named touchless": {
			version: workflow.DefaultVersion,
			entries: []string{"tick_named_touchless", "run_named_touchless"},
		},
		"recorded after, named touchless": {
			version: 1,
			entries: []string{"tick_named_touchless", "run_named_touchless"},
			wantErr: `spec name "touchless" differs from "e2e_touchless_pipeline"`,
		},
		"recorded after, named as the catalog tag": {
			version:        1,
			entries:        []string{"tick_one", "run_live"},
			wantRegistered: true,
		},
	}
	for name, tc := range cases {
		for _, entry := range tc.entries {
			name, tc, entry := name, tc, entry
			t.Run(name+"/"+entry, func(t *testing.T) {
				t.Parallel()
				cluster := newFakeCluster().withRole("screening", "n1", "n2")
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				env.OnGetVersion(pipelineRegistrationChangeID, workflow.DefaultVersion, 1).Return(tc.version)
				err := runLiveEntryIn(t, env, cluster, entry)
				if tc.wantErr != "" {
					if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("error = %v, want %q", err, tc.wantErr)
					}
					if len(cluster.calls) != 0 {
						t.Errorf("calls = %v, want no capability reached", cluster.calls)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(cluster.runTags, []string{pipeline.E2ETouchlessPipelineTag}) {
					t.Errorf("run minted tagged %v, want the catalog tag %q", cluster.runTags, pipeline.E2ETouchlessPipelineTag)
				}
				if registered := len(cluster.registered) == 1; registered != tc.wantRegistered {
					t.Errorf("registered = %+v, want a registration %v", cluster.registered, tc.wantRegistered)
				}
			})
		}
	}
}

// the name is the tag every run carries, so a name longer than a run tag
// fails at load
func TestSpecNameLengthCap(t *testing.T) {
	t.Parallel()
	for length, wantErr := range map[int]bool{128: false, 129: true} {
		length, wantErr := length, wantErr
		t.Run(strconv.Itoa(length), func(t *testing.T) {
			t.Parallel()
			dict := engineRootDict()
			dict["name"] = strings.Repeat("a", length)
			_, err := New(Deps{}).resolveSpec(dict)
			if refused := err != nil && strings.Contains(err.Error(), "at most 128"); refused != wantErr || (err != nil && !refused) {
				t.Fatalf("resolveSpec(%d-char name) error = %v, want error %v", length, err, wantErr)
			}
		})
	}
}

// a removed key is a typo now, like any other unknown root key
func TestSpecRefusesRunSelectionTag(t *testing.T) {
	t.Parallel()
	dict := engineRootDict()
	dict["run_selection_tag"] = "e2e_touchless_pipeline"
	if _, err := New(Deps{}).resolveSpec(dict); err == nil || !strings.Contains(err.Error(), "run_selection_tag") {
		t.Fatalf("resolveSpec error = %v, want run_selection_tag refused", err)
	}
}

// the encoding is the dict as the script wrote it: two dicts differing in
// one knob are two specs, and key order never matters
func TestSpecEncodingIsTheRawDict(t *testing.T) {
	t.Parallel()
	module := New(Deps{})
	first, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatal(err)
	}
	again, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatal(err)
	}
	knobbed := engineRootDict()
	knobbed["phases"].([]any)[0].(map[string]any)["max_test_runs"] = 3
	changed, err := module.resolveSpec(knobbed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.encoded, again.encoded) || bytes.Equal(first.encoded, changed.encoded) {
		t.Fatalf("encodings = %s, %s, %s; want equal dicts equal and a changed knob different", first.encoded, again.encoded, changed.encoded)
	}
}
