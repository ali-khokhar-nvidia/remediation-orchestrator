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

// pipeline.DecodeSpecPhases cannot import this parser, so it copies two of its
// rules: a phase's name is NormalizePhaseToken of its "name", and its scope
// level is rack only for grouping.unit rack, else domain. The two must never
// drift, or the store would file overrides and check transitions against
// phases no tick runs
func TestDecodeSpecPhasesAgreesWithTheParser(t *testing.T) {
	t.Parallel()
	// phase builds a phase dict on the one test role; grouping "" leaves the
	// key out, and next "" makes the phase terminal
	phase := func(name, grouping, launch, next string, minNodes int) map[string]any {
		out := map[string]any{
			"name": name, "role": "screening", "suites": []any{strings.ToLower(strings.TrimSpace(name))},
			"launch": map[string]any{"unit": launch}, "min_nodes": minNodes, "max_test_runs": 1,
			"on_pass": map[string]any{"to_role": "screening"},
		}
		if grouping != "" {
			out["grouping"] = map[string]any{"unit": grouping}
		}
		if next != "" {
			out["on_pass"] = map[string]any{"to": next, "via": "history"}
		}
		return out
	}
	spec := func(phases ...map[string]any) map[string]any {
		suites := map[string]any{}
		raw := make([]any, 0, len(phases))
		for _, p := range phases {
			suite := p["suites"].([]any)[0].(string)
			suites[suite] = map[string]any{"script_name": "st", "workflow_name": suite}
			raw = append(raw, p)
		}
		return map[string]any{
			"name": pipeline.E2ETouchlessPipelineTag,
			"bindings": map[string]any{
				"role_bindings":        map[string]any{"screening": "r-screening"},
				"notification_channel": "#pipeline-alerts",
			},
			"suites": suites,
			"phases": raw,
		}
	}
	cases := map[string]struct {
		raw  map[string]any
		want []pipeline.SpecPhase
	}{
		"rack-grouped": {
			raw:  spec(phase("fast_in_rack", "rack", "rack", "", 2)),
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseFastInRack, ScopeLevel: pipeline.ScopeLevelRack}},
		},
		"node-grouped": {
			raw:  spec(phase("SNST", "node", "node", "", 1)),
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseSNST, ScopeLevel: pipeline.ScopeLevelDomain}},
		},
		"no grouping unit": {
			raw:  spec(phase("MNST", "", "domain", "", 2)),
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain}},
		},
		"five phases": {
			raw: spec(
				phase(" snst ", "node", "node", "FAST_IN_RACK", 1),
				phase("FAST_IN_RACK", "rack", "rack", "MNST", 2),
				phase("MNST", "", "domain", "MRST", 2),
				phase("MRST", "domain", "domain", "WLST", 2),
				phase("WLST", "domain", "domain", "", 2),
			),
			want: []pipeline.SpecPhase{
				{Name: pipeline.PhaseSNST, ScopeLevel: pipeline.ScopeLevelDomain},
				{Name: pipeline.PhaseFastInRack, ScopeLevel: pipeline.ScopeLevelRack},
				{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain},
				{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
				{Name: pipeline.PhaseWLST, ScopeLevel: pipeline.ScopeLevelDomain},
			},
		},
	}
	for name, tc := range cases {
		name, tc := name, tc
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			parsed, err := parseTestSpec(tc.raw)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			fromParser := make([]pipeline.SpecPhase, 0, len(parsed.Phases))
			for _, p := range parsed.Phases {
				scopeLevel := pipeline.ScopeLevelDomain
				if p.GroupingUnit == groupingUnitRack {
					scopeLevel = pipeline.ScopeLevelRack
				}
				fromParser = append(fromParser, pipeline.SpecPhase{Name: p.Name, ScopeLevel: scopeLevel})
			}
			decoded, err := pipeline.DecodeSpecPhases(parsed.encoded)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !slices.Equal(decoded, fromParser) {
				t.Errorf("decoded %+v, parser %+v; want them equal", decoded, fromParser)
			}
			if !slices.Equal(fromParser, tc.want) {
				t.Errorf("parser %+v, want %+v", fromParser, tc.want)
			}
		})
	}
}

// a tick recorded after registration takes any workflow a script runs as for
// a pipeline: no catalog entry is needed to register it and mint its run
func TestLiveTickRegistersAnUncatalogedWorkflow(t *testing.T) {
	t.Parallel()
	running := pipeline.PipelineScope{ScriptName: "engine_smoke.star", EntrypointName: "run_live"}
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", New(cluster.deps()))))
	err := runScriptEntrypoint(rt, registrationScript, "run_live", func(ctx workflow.Context) workflow.Context {
		return runningWorkflowCtx(ctx, running.ScriptName, running.EntrypointName)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(cluster.registered) != 1 || cluster.registered[0].Scope != running {
		t.Fatalf("registered = %+v, want %v", cluster.registered, running)
	}
	if len(cluster.runScopes) != 1 || cluster.runScopes[0] != running {
		t.Errorf("runs minted under %v, want %v", cluster.runScopes, running)
	}
}
