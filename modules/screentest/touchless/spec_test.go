// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

// parseTestSpec loads a raw spec dict the way every fixture in this package
// authors it
func parseTestSpec(raw map[string]any) (*pipelineSpec, error) {
	return parsePipelineSpec(raw, PlatformSlurm)
}

func TestParsePhaseSpecRejectsWrongTypes(t *testing.T) {
	tests := []struct {
		name string
		raw  map[string]any
		want string
	}{
		{name: "missing name", raw: map[string]any{"role": "r"}, want: "name"},
		{name: "missing role", raw: map[string]any{"name": "SNST"}, want: "missing required field role"},
		{name: "present-but-empty role rejected", raw: map[string]any{"name": "SNST", "role": ""}, want: "role is empty; name the role"},
		{name: "non-integer min_nodes", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": "twelve"}, want: "min_nodes"},
		{name: "non-list suites", raw: map[string]any{"name": "SNST", "role": "r", "suites": 7}, want: "suites"},
		{name: "non-string suite entry", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"ok", 3}, "launch": map[string]any{"unit": "domain"}}, want: "suites"},
		{name: "non-dict on_fail entry", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 12, "on_fail": map[string]any{"node": "breakfix"}}, want: "on_fail"},
		{name: "unsupported grouping unit rejected by name", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "cluster"}}, want: "cluster"},
		{name: "rack-grouped phase without min_nodes rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "rack"}, "launch": map[string]any{"unit": "rack"}}, want: "min_nodes"},
		{name: "group-scoped phase without min_nodes rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "domain"}, "launch": map[string]any{"unit": "domain"}}, want: "min_nodes"},
		{name: "zero min_nodes rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 0}, want: "at least 1"},
		{name: "zero max_test_runs rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 12, "max_test_runs": 0}, want: "max_test_runs"},
		{name: "negative stagger rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 12, "stagger_seconds": -5}, want: "stagger_seconds must be at least 1"},
		{name: "zero stagger rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 12, "stagger_seconds": 0}, want: "stagger_seconds must be at least 1"},
		{name: "whitespace-only name rejected", raw: map[string]any{"name": "  ", "role": "r"}, want: "name"},
		{name: "whitespace-only role rejected", raw: map[string]any{"name": "SNST", "role": " "}, want: "role is empty"},
		{name: "edge and terminal to_role together rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_pass": map[string]any{"to": "MNST", "via": "history", "to_role": "healthy"}}, want: "declares both an on_pass edge"},
		{name: "empty suite entry rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{" "}, "launch": map[string]any{"unit": "domain"}}, want: "empty entry"},
		{name: "duplicate suite entry rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"mnst", "mnst"}, "launch": map[string]any{"unit": "domain"}}, want: "twice"},
		{name: "wrong-typed on_fail to_role rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_fail": map[string]any{"node": map[string]any{"to_role": 42}}}, want: "to_role"},
		{name: "wrong-typed on_pass to rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_pass": map[string]any{"to": 42}}, want: "to"},
		{name: "wrong-typed grouping unit rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": 42}}, want: "unit"},
		{name: "unsupported on_fail level rejected by name", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_fail": map[string]any{"rack": map[string]any{"to_role": "breakfix"}}}, want: "rack"},
		{name: "reserved phase name rejected", raw: map[string]any{"name": "none", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}}, want: "reserved"},
		{name: "non-integral min_nodes rejected", raw: map[string]any{"name": "MNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 12.5}, want: "integer"},
		{name: "unknown top-level key rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "min_node": 1}, want: "min_node"},
		{name: "unknown grouping key rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node", "modes": "pair"}, "launch": map[string]any{"unit": "node"}}, want: `unknown key "modes"`},
		{name: "present-but-empty grouping unit rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "min_nodes": 2, "grouping": map[string]any{"unit": ""}}, want: "grouping unit is empty"},
		{name: "unknown on_pass key rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_pass": map[string]any{"to": "MNST", "via": "history", "toRole": "healthy"}}, want: "toRole"},
		{name: "unknown on_fail entry key rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_fail": map[string]any{"node": map[string]any{"role": "breakfix"}}}, want: `unknown key "role"`},
		{name: "unknown top-level key error names the phase", raw: map[string]any{"name": "snst", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "min_node": 1}, want: `phase "SNST"`},
		{name: "min_nodes above 1 on a node-grouped phase rejected", raw: map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "min_nodes": 2}, want: "impossible"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := parsePhaseSpec(tt.raw)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestParsePhaseSpecDefaults(t *testing.T) {
	spec, _, err := parsePhaseSpec(map[string]any{
		"name": "snst", "role": "screening",
		"suites":   []any{"s"},
		"grouping": map[string]any{"unit": "node"},
		"launch":   map[string]any{"unit": "node"},
	})
	if err != nil {
		t.Fatalf("parsePhaseSpec: %v", err)
	}
	if spec.Name != "SNST" {
		t.Errorf("name = %q, want normalized SNST", spec.Name)
	}
	// min_nodes may default only for node-grouped phases (the quorum is the
	// node itself); group-scoped phases must declare it
	if spec.MinNodes != 1 || spec.MaxTestRuns != 1 {
		t.Errorf("defaults = min %d, runs %d, want 1, 1", spec.MinNodes, spec.MaxTestRuns)
	}

	domainSpec, _, err := parsePhaseSpec(map[string]any{
		"name": "mnst", "role": "screening", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 12,
	})
	if err != nil {
		t.Fatalf("parsePhaseSpec: %v", err)
	}
	if domainSpec.GroupingUnit != groupingUnitDomain {
		t.Errorf("grouping unit = %q, want domain default", domainSpec.GroupingUnit)
	}
	if domainSpec.MinNodes != 12 {
		t.Errorf("min nodes = %d, want 12", domainSpec.MinNodes)
	}
}

// an authored on_pass key must name its value: an empty to, via, or to_role
// refuses by key instead of falling through to absence semantics, where a
// templating slip would silently rewrite the declared edge
func TestParsePhaseSpecRefusesEmptyOnPassDestinations(t *testing.T) {
	tests := []struct {
		name   string
		onPass map[string]any
		want   string
	}{
		{"empty to", map[string]any{"to": ""}, "on_pass to is empty"},
		{"whitespace to", map[string]any{"to": "  "}, "on_pass to is empty"},
		{"whitespace to_role beside a declared edge", map[string]any{"to": "MNST", "via": "history", "to_role": " "}, "on_pass to_role is empty"},
		{"empty via on a terminal", map[string]any{"to_role": "healthy", "via": ""}, "on_pass via is empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := parsePhaseSpec(map[string]any{
				"name": "snst", "role": "screening",
				"suites":   []any{"s"},
				"grouping": map[string]any{"unit": "node"},
				"launch":   map[string]any{"unit": "node"},
				"on_pass":  tt.onPass,
			})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want the authored-empty key refused with %q", err, tt.want)
			}
		})
	}
}

// an authored on_fail entry without a destination must refuse at load,
// naming the phase and the granularity: reading it as "hold in place" would
// let a typo silently rewrite the declared routing policy
func TestParsePhaseSpecRefusesOnFailWithoutDestination(t *testing.T) {
	for name, entry := range map[string]map[string]any{
		"absent to_role":     {},
		"whitespace to_role": {"to_role": " "},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := parsePhaseSpec(map[string]any{
				"name": "snst", "role": "r",
				"suites":   []any{"s"},
				"grouping": map[string]any{"unit": "node"},
				"launch":   map[string]any{"unit": "node"},
				"on_fail":  map[string]any{"node": entry},
			})
			if err == nil || !strings.Contains(err.Error(), `phase "SNST"`) || !strings.Contains(err.Error(), `on_fail["node"]`) {
				t.Errorf("err = %v, want a refusal naming the phase and the granularity", err)
			}
		})
	}
}

// the return policy parses on the edge, fail-closed: an unknown value must
// never be read as one of the known resets
func TestParsePhaseSpecOnFailReturnPolicy(t *testing.T) {
	parse := func(entry map[string]any) (phaseSpec, error) {
		spec, _, err := parsePhaseSpec(map[string]any{
			"name": "snst", "role": "r",
			"suites":   []any{"s"},
			"grouping": map[string]any{"unit": "node"},
			"launch":   map[string]any{"unit": "node"},
			"on_fail":  map[string]any{"node": entry},
		})
		return spec, err
	}
	spec, err := parse(map[string]any{"to_role": "breakfix", "on_return": "credit"})
	if err != nil {
		t.Fatalf("parsePhaseSpec: %v", err)
	}
	if edge := spec.OnFailEdges["node"]; edge.ToRole != "breakfix" || edge.OnReturn != returnCredit {
		t.Errorf("edge = %+v, want the authored destination and return policy", edge)
	}
	for name, value := range map[string]any{"reset_test removed": "reset_test", "reset_pipeline removed": "reset_pipeline", "unknown value": "retry", "empty value": " ", "non-string": 3} {
		t.Run(name, func(t *testing.T) {
			if _, err := parse(map[string]any{"to_role": "breakfix", "on_return": value}); err == nil ||
				!strings.Contains(err.Error(), "must be one of credit, retest_phase") {
				t.Errorf("err = %v, want the on_return value refused by name", err)
			}
		})
	}
}

// stagger_seconds is bounded by what a duration can represent: past the cap
// the nanosecond multiply wraps, so the parse refuses the value by name
func TestParsePhaseSpecStaggerBounds(t *testing.T) {
	base := func(stagger any) map[string]any {
		return map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "stagger_seconds": stagger}
	}
	if spec, _, err := parsePhaseSpec(base(int64(1))); err != nil || spec.Stagger != time.Second {
		t.Errorf("one-second stagger = (%v, %v), want it accepted", spec.Stagger, err)
	}
	omitted := base(nil)
	delete(omitted, "stagger_seconds")
	if spec, _, err := parsePhaseSpec(omitted); err != nil || spec.Stagger != time.Second {
		t.Errorf("omitted stagger = (%v, %v), want the one-second default", spec.Stagger, err)
	}
	spec, _, err := parsePhaseSpec(base(int64(maxWholeSeconds)))
	if err != nil || spec.Stagger != time.Duration(maxWholeSeconds)*time.Second {
		t.Errorf("boundary stagger = (%v, %v), want the cap itself accepted", spec.Stagger, err)
	}
	if _, _, err := parsePhaseSpec(base(int64(maxWholeSeconds + 1))); err == nil || !strings.Contains(err.Error(), "does not fit in a duration") {
		t.Errorf("err = %v, want the overflowing stagger refused by name", err)
	}
	// a giant negative would wrap positive on the multiply and dodge the
	// plain negative check, which is why the magnitude cap is symmetric
	if _, _, err := parsePhaseSpec(base(int64(-maxWholeSeconds - 1))); err == nil || !strings.Contains(err.Error(), "does not fit in a duration") {
		t.Errorf("err = %v, want the wrapping negative stagger refused by name", err)
	}
}

// integerValue refuses what int64 cannot represent before converting:
// converting an out-of-range float64 is implementation-defined, so an absurd
// spec number must never reach the conversion
func TestIntegerValue(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  int
		ok    bool
	}{
		{"int", 7, 7, true},
		{"int64", int64(9), 9, true},
		{"large but legal float", 1e15, 1_000_000_000_000_000, true},
		{"fractional", 1.5, 0, false},
		{"beyond int64", 1e30, 0, false},
		{"beyond int64 negative", -1e30, 0, false},
		// float64(MaxInt64) rounds up to 2^63 — one past MaxInt64 — so the
		// nearest float to the cap is already out of range and must be refused
		{"float at the upper boundary", float64(math.MaxInt64), 0, false},
		// float64(MinInt64) is -2^63 exactly, which int64 does represent
		{"float at the lower boundary", float64(math.MinInt64), math.MinInt64, true},
		{"non-number", "12", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := integerValue(tt.value)
			if got != tt.want || ok != tt.ok {
				t.Errorf("integerValue(%v) = (%d, %v), want (%d, %v)", tt.value, got, ok, tt.want, tt.ok)
			}
		})
	}
}

// via is spec data like every other key: surrounding whitespace is not meaning
func TestParsePhaseSpecTrimsVia(t *testing.T) {
	spec, _, err := parsePhaseSpec(map[string]any{
		"name": "snst", "role": "screening",
		"suites":   []any{"s"},
		"grouping": map[string]any{"unit": "node"},
		"launch":   map[string]any{"unit": "node"},
		"on_pass":  map[string]any{"to": "MNST", "via": " move "},
	})
	if err != nil {
		t.Fatalf("parsePhaseSpec: %v", err)
	}
	if spec.OnPassMechanism != passMechanismMove {
		t.Errorf("via = %q, want move", spec.OnPassMechanism)
	}
}

// launch.mode is a spec knob: omitted selects all-or-nothing, stated values
// are validated, and a rejection names the field and the legal values
func TestParsePhaseSpecLaunchMode(t *testing.T) {
	launch := map[string]any{"unit": "domain"}
	base := map[string]any{"name": "SNST", "role": "screening", "suites": []any{"snst"}, "launch": launch, "min_nodes": 16}

	spec, _, err := parsePhaseSpec(base)
	if err != nil {
		t.Fatalf("parsePhaseSpec: %v", err)
	}
	if spec.LaunchMode != pipeline.LaunchModeAllOrNothing {
		t.Errorf("default launch mode = %q, want %q", spec.LaunchMode, pipeline.LaunchModeAllOrNothing)
	}

	launch["mode"] = "half_maybe"
	if _, _, err = parsePhaseSpec(base); err == nil || !strings.Contains(err.Error(), `launch.mode "half_maybe" must be`) {
		t.Errorf("unknown mode = %v, want a rejection naming launch.mode", err)
	}

	// available is legal at any grouping: the launch floor restates the
	// readiness gate's effective quorum
	launch["mode"] = "available"
	if spec, _, err := parsePhaseSpec(base); err != nil || spec.LaunchMode != pipeline.LaunchModeAvailable {
		t.Errorf("available on a domain-grouped phase = (%q, %v), want it accepted", spec.LaunchMode, err)
	}
	base["grouping"] = map[string]any{"unit": "node"}
	delete(base, "min_nodes")
	if spec, _, err := parsePhaseSpec(base); err != nil || spec.LaunchMode != pipeline.LaunchModeAvailable {
		t.Errorf("available on a node-grouped phase = (%q, %v), want it accepted", spec.LaunchMode, err)
	}

	// the phase-level key is refused by name, pointing at its new home
	base["launch_mode"] = "available"
	if _, _, err := parsePhaseSpec(base); err == nil || !strings.Contains(err.Error(), "launch_mode moved to launch.mode") {
		t.Errorf("phase-level launch_mode = %v, want it refused toward launch.mode", err)
	}
}

func TestParsePhaseSpecRejectsNonTokenNames(t *testing.T) {
	raw := map[string]any{
		"name": "my phase!", "role": "screening",
		"suites":   []any{"snst"},
		"grouping": map[string]any{"unit": "node"},
		"launch":   map[string]any{"unit": "node"},
		"on_pass":  map[string]any{"to_role": "screening"},
	}
	// phase name with a space and punctuation would ride into run tags and
	// the projection as an illegal token
	if _, _, err := parsePhaseSpec(raw); err == nil || !strings.Contains(err.Error(), "letters, digits") {
		t.Errorf("err = %v, want the non-token phase name rejected at parse", err)
	}
}

func TestParsePhaseSpecLaunchCombine(t *testing.T) {
	base := func() map[string]any {
		return map[string]any{
			"name": "mrst", "role": "multi_rack",
			"suites":    []any{"mrst"},
			"min_nodes": 12,
			"grouping":  map[string]any{"unit": "domain"},
			"launch":    map[string]any{"unit": "domain", "combine": 2},
			"on_pass":   map[string]any{"to_role": "multi_rack"},
		}
	}
	spec, _, err := parsePhaseSpec(base())
	if err != nil || spec.LaunchCombine != 2 || spec.LaunchUnit != groupingUnitDomain {
		t.Errorf("combine launch = (%q, %d, %v), want domain pairs accepted", spec.LaunchUnit, spec.LaunchCombine, err)
	}

	raw := base()
	raw["launch"] = map[string]any{"unit": "domain", "combine": 8}
	if spec, _, err := parsePhaseSpec(raw); err != nil || spec.LaunchCombine != 8 {
		t.Errorf("combine 8 = (%d, %v), want sets of eight accepted", spec.LaunchCombine, err)
	}

	raw = base()
	raw["launch"] = map[string]any{"unit": "domain"}
	if spec, _, err := parsePhaseSpec(raw); err != nil || spec.LaunchCombine != 1 {
		t.Errorf("omitted combine = (%d, %v), want 1", spec.LaunchCombine, err)
	}

	raw = base()
	raw["grouping"] = map[string]any{"unit": "node"}
	raw["launch"] = map[string]any{"unit": "node", "combine": 2}
	delete(raw, "min_nodes")
	if _, _, err := parsePhaseSpec(raw); err == nil || !strings.Contains(err.Error(), "launch.combine is not defined for a node launch unit") {
		t.Errorf("combine over node launch units error = %v, want it refused; its semantics are undefined", err)
	}
}

// each load rule of the launch section refuses with a named error that
// teaches the rule, and the coarsening shapes the fixtures use load
func TestParsePhaseSpecLaunchLoadRules(t *testing.T) {
	phase := func(grouping, launch map[string]any) map[string]any {
		raw := map[string]any{"name": "SNST", "role": "r", "suites": []any{"s"}, "min_nodes": 1}
		if grouping != nil {
			raw["grouping"] = grouping
		}
		if launch != nil {
			raw["launch"] = launch
		}
		return raw
	}
	refused := []struct {
		name     string
		grouping map[string]any
		launch   map[string]any
		want     string
	}{
		{"missing launch", map[string]any{"unit": "node"}, nil, `phase "SNST": missing required launch`},
		{"launch without unit", map[string]any{"unit": "node"}, map[string]any{"combine": 2}, "launch.unit is required"},
		{"empty launch unit", map[string]any{"unit": "node"}, map[string]any{"unit": ""}, "launch unit is empty"},
		{"unknown launch unit", map[string]any{"unit": "node"}, map[string]any{"unit": "cluster"}, `launch unit "cluster" must be one of node, rack, domain`},
		{"unknown launch key", map[string]any{"unit": "node"}, map[string]any{"unit": "domain", "units": "x"}, `unknown key "units"`},
		{
			"launch finer than grouping",
			map[string]any{"unit": "domain"},
			map[string]any{"unit": "node"},
			`phase "SNST": launch.unit node is finer than grouping.unit domain; members judged together must launch together`,
		},
		{"launch finer than grouping, rack under domain", map[string]any{"unit": "domain"}, map[string]any{"unit": "rack"}, "launch.unit rack is finer than grouping.unit domain"},
		{"launch finer than grouping, node under rack", map[string]any{"unit": "rack"}, map[string]any{"unit": "node"}, "launch.unit node is finer than grouping.unit rack"},
		{"launch finer than the default grouping", nil, map[string]any{"unit": "node"}, "launch.unit node is finer than grouping.unit domain"},
		{"empty launch.mode", map[string]any{"unit": "domain"}, map[string]any{"unit": "domain", "mode": ""}, `launch.mode "" must be`},
		{"combine of one", map[string]any{"unit": "domain"}, map[string]any{"unit": "domain", "combine": 1}, "launch.combine 1 must be at least 2"},
		{"combine negative", map[string]any{"unit": "domain"}, map[string]any{"unit": "domain", "combine": -2}, "launch.combine -2 must be at least 2"},
		{"combine not an integer", map[string]any{"unit": "domain"}, map[string]any{"unit": "domain", "combine": true}, "combine must be an integer"},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := parsePhaseSpec(phase(tt.grouping, tt.launch))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
	accepted := []struct {
		name               string
		grouping, launch   map[string]any
		wantGroup, wantRun groupingUnit
	}{
		{"node judged, domain launched", map[string]any{"unit": "node"}, map[string]any{"unit": "domain"}, groupingUnitNode, groupingUnitDomain},
		{"node judged, node launched", map[string]any{"unit": "node"}, map[string]any{"unit": "node"}, groupingUnitNode, groupingUnitNode},
		{"domain judged, domain launched", map[string]any{"unit": "domain"}, map[string]any{"unit": "domain"}, groupingUnitDomain, groupingUnitDomain},
		{"rack judged, rack launched", map[string]any{"unit": "rack"}, map[string]any{"unit": "rack"}, groupingUnitRack, groupingUnitRack},
		{"rack judged, domain launched", map[string]any{"unit": "rack"}, map[string]any{"unit": "domain"}, groupingUnitRack, groupingUnitDomain},
		{"node judged, rack launched", map[string]any{"unit": "node"}, map[string]any{"unit": "rack"}, groupingUnitNode, groupingUnitRack},
	}
	for _, tt := range accepted {
		t.Run(tt.name, func(t *testing.T) {
			spec, _, err := parsePhaseSpec(phase(tt.grouping, tt.launch))
			if err != nil || spec.GroupingUnit != tt.wantGroup || spec.LaunchUnit != tt.wantRun {
				t.Errorf("parsed = (%q, %q, %v), want (%q, %q)", spec.GroupingUnit, spec.LaunchUnit, err, tt.wantGroup, tt.wantRun)
			}
		})
	}
}

func rootDict() map[string]any {
	return map[string]any{
		"name":     pipeline.E2ETouchlessPipelineTag,
		"bindings": rootBindingsDict(),
		"suites": map[string]any{
			"snst":          map[string]any{"script_name": "st", "workflow_name": "snst"},
			"snst_advisory": map[string]any{"script_name": "st", "workflow_name": "snst_advisory", "advisory_on_failure": true},
			"mnst":          map[string]any{"script_name": "st", "workflow_name": "mnst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suites": []any{"snst", "snst_advisory"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 1,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
			},
			map[string]any{
				"name": "MNST", "role": "screening",
				"suites": []any{"mnst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 3,
				"on_pass": map[string]any{"to_role": "screening"},
			},
		},
	}
}

func TestParsePipelineSpecResolvesTheWhole(t *testing.T) {
	spec, err := parseTestSpec(rootDict())
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if spec.Name != pipeline.E2ETouchlessPipelineTag || len(spec.Phases) != 2 {
		t.Fatalf("spec = %+v, want the declared name and both phases", spec)
	}
	// the graph is resolved at load, not re-derived per tick
	if spec.Phases[0].NextPhaseRole != "screening" {
		t.Errorf("next-phase role = %q, want it resolved", spec.Phases[0].NextPhaseRole)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	if prerequisite, entryErr := spec.prerequisiteOf(snst); entryErr != nil || prerequisite != nil {
		t.Errorf("entry phase prerequisite = (%v, %v), want none", prerequisite, entryErr)
	}
	mnst, mnstErr := spec.phaseByName("MNST")
	if mnstErr != nil {
		t.Fatalf("phaseByName: %v", mnstErr)
	}
	prerequisite, prereqErr := spec.prerequisiteOf(mnst)
	if prereqErr != nil || prerequisite == nil || prerequisite.Name != "SNST" {
		t.Errorf("prerequisite = (%+v, %v), want the phase MNST is owed", prerequisite, prereqErr)
	}
	tests := snst.Suites
	if len(tests) != 2 {
		t.Fatalf("tests = %+v, want one test per listed suite", tests)
	}
	if tests[0].name() != "st/snst" || tests[1].name() != "st/snst_advisory" || !tests[1].AdvisoryOnFailure {
		t.Errorf("tests = %+v, want declaration order with the advisory flag carried", tests)
	}
}

func TestParsePipelineSpecRefusals(t *testing.T) {
	edit := func(mutate func(map[string]any)) map[string]any {
		raw := rootDict()
		mutate(raw)
		return raw
	}
	withSuite := func(entry any) map[string]any {
		return edit(func(raw map[string]any) { raw["suites"].(map[string]any)["snst"] = entry })
	}
	tests := []struct {
		name string
		raw  map[string]any
		want string
	}{
		{"unknown root key", edit(func(raw map[string]any) { raw["phase"] = []any{} }), `unknown key "phase"`},
		{"missing name", edit(func(raw map[string]any) { delete(raw, "name") }), "no name"},
		{"blank name", edit(func(raw map[string]any) { raw["name"] = "  " }), "no name"},
		{"wrong-typed name", edit(func(raw map[string]any) { raw["name"] = 7 }), "name must be a string"},
		{"no suites", edit(func(raw map[string]any) { delete(raw, "suites") }), "no suites"},
		// a wrong-typed value must read as a typo, never as an omission
		{"wrong-typed suites value", edit(func(raw map[string]any) { raw["suites"] = "snst" }), "suites must be a dict of suite names to test dicts"},
		{"list suite", withSuite([]any{map[string]any{"script_name": "st", "workflow_name": "w"}}), "must be a test dict"},
		{"non-dict suite", withSuite("st"), "must be a test dict"},
		{"test without workflow", withSuite(map[string]any{"script_name": "st"}), "without workflow_name"},
		{"test without script", withSuite(map[string]any{"workflow_name": "w"}), "without script_name"},
		{"test without either name", withSuite(map[string]any{"advisory_on_failure": true}), "without script_name and workflow_name"},
		{"non-bool advisory", withSuite(map[string]any{"script_name": "st", "workflow_name": "w", "advisory_on_failure": "yes"}), "must be a bool"},
		{"unknown suite test key", withSuite(map[string]any{"script_name": "st", "workflow_name": "w", "advisory": true}), `unknown key "advisory"`},
		{"no phases", edit(func(raw map[string]any) { raw["phases"] = []any{} }), "no phases"},
		{"wrong-typed phases value", edit(func(raw map[string]any) { raw["phases"] = "SNST" }), "phases must be a list of phase dicts"},
		{"non-dict phase", edit(func(raw map[string]any) { raw["phases"] = []any{"SNST"} }), "not a dict"},
		{"phase names an undeclared suite", edit(func(raw map[string]any) {
			raw["phases"].([]any)[1].(map[string]any)["suites"] = []any{"wlst"}
		}), "does not declare"},
		{"declared suite no phase runs", edit(func(raw map[string]any) {
			raw["suites"].(map[string]any)["wlst"] = map[string]any{"script_name": "st", "workflow_name": "wlst"}
		}), "no phase runs"},
		// the mechanism vocabulary is closed at load, not at routing: an
		// unknown via must never survive the parse to fail mid-tick
		{"unknown via on an edge", edit(func(raw map[string]any) {
			raw["phases"].([]any)[0].(map[string]any)["on_pass"] = map[string]any{"to": "MNST", "via": "teleport"}
		}), "unknown pass mechanism"},
		{"via on a terminal", edit(func(raw map[string]any) {
			raw["phases"].([]any)[1].(map[string]any)["on_pass"] = map[string]any{"to_role": "screening", "via": "teleport"}
		}), "terminal but declares pass mechanism"},
		// the both-declared contradiction wins over any derived-vocabulary
		// refusal the same shape would also trip (here the to_role names a
		// testing role): the author gets the shape error, not a consequence
		{"edge beside a terminal to_role reports the contradiction", edit(func(raw map[string]any) {
			raw["phases"].([]any)[0].(map[string]any)["on_pass"] = map[string]any{"to": "MNST", "via": "history", "to_role": "screening"}
		}), "declares both an on_pass edge"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseTestSpec(tt.raw)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
}

// a merge is legal graph vocabulary the readiness gate cannot judge yet, so
// the load refuses it instead of silently judging one arm
func TestParsePipelineSpecRefusesMerges(t *testing.T) {
	raw := rootDict()
	raw["suites"].(map[string]any)["wlst"] = map[string]any{"script_name": "st", "workflow_name": "wlst"}
	raw["phases"] = append(raw["phases"].([]any), map[string]any{
		"name": "WLST", "role": "screening",
		"suites": []any{"wlst"}, "launch": map[string]any{"unit": "domain"}, "min_nodes": 2,
		"on_pass": map[string]any{"to": "MNST", "via": "history"},
	})
	if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), "one prerequisite") {
		t.Errorf("merge = %v, want it refused at load", err)
	}
}

// one suite at two phases would read as one evidence set: reads carry no
// pipeline phase
func TestParsePipelineSpecRefusesSuiteAtTwoPhases(t *testing.T) {
	raw := rootDict()
	raw["phases"].([]any)[1].(map[string]any)["suites"] = []any{"snst"}
	_, err := parseTestSpec(raw)
	if err == nil || !strings.Contains(err.Error(), "cannot tell the phases apart") {
		t.Errorf("err = %v, want the shared suite refused", err)
	}
}

// handoffSpec is rootDict with two failure destinations and a graduation
// target — the three shapes hold_policy validation distinguishes
func handoffSpec() map[string]any {
	raw := rootDict()
	raw["bindings"] = testBindings([]string{"screening"}, []string{"breakfix", "quarantine", "healthy"})
	phases := raw["phases"].([]any)
	phases[0].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}}
	phases[1].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "quarantine"}}
	phases[1].(map[string]any)["on_pass"] = map[string]any{"to_role": "healthy"}
	return raw
}

// coveredPolicy is the smallest legal hold_policy for handoffSpec's
// handoffs; tests that probe one refusal start from it so coverage errors
// never mask theirs
func coveredPolicy() map[string]any {
	return map[string]any{
		"breakfix":   map[string]any{"wait_seconds": 60},
		"quarantine": "never",
	}
}

// a suite map key is spec data like the references to it: stored trimmed, so
// a padded key resolves against a trimmed reference instead of false-refusing
func TestParsePipelineSpecTrimsSuiteKeys(t *testing.T) {
	raw := rootDict()
	suites := raw["suites"].(map[string]any)
	suites[" mnst "] = suites["mnst"]
	delete(suites, "mnst")
	spec, err := parseTestSpec(raw)
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	if len(mnst.Suites) != 1 || mnst.Suites[0].SuiteName != "mnst" {
		t.Errorf("MNST tests = %+v, want the padded key resolved trimmed", mnst.Suites)
	}

	// two keys landing on one trimmed name would silently keep one suite
	dup := rootDict()
	dup["suites"].(map[string]any)[" mnst "] = map[string]any{"script_name": "st", "workflow_name": "other"}
	if _, err := parseTestSpec(dup); err == nil || !strings.Contains(err.Error(), "twice") {
		t.Errorf("err = %v, want the trim collision refused", err)
	}
}

// every key a key list admits must be read by the parse: a listed-but-unread
// key would pass rejectUnknownKeys and then silently do nothing — the same
// disease the unknown-key refusal prevents, from the other side. The probe
// value is a type no parse admits, so a read key must error on it
func TestEveryListedSpecKeyIsRead(t *testing.T) {
	type junk struct{}
	probes := map[string]struct {
		keys  []string
		place func(raw map[string]any, key string)
	}{
		"rootSpecKeys": {rootSpecKeys, func(raw map[string]any, key string) {
			raw[key] = junk{}
		}},
		"phaseSpecKeys": {phaseSpecKeys, func(raw map[string]any, key string) {
			raw["phases"].([]any)[0].(map[string]any)[key] = junk{}
		}},
		"groupingKeys": {groupingKeys, func(raw map[string]any, key string) {
			raw["phases"].([]any)[0].(map[string]any)["grouping"] = map[string]any{key: junk{}}
		}},
		"onPassKeys": {onPassKeys, func(raw map[string]any, key string) {
			raw["phases"].([]any)[0].(map[string]any)["on_pass"].(map[string]any)[key] = junk{}
		}},
		"onFailEntryKeys": {onFailEntryKeys, func(raw map[string]any, key string) {
			raw["phases"].([]any)[0].(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{key: junk{}}}
		}},
		"suiteKeys": {suiteKeys, func(raw map[string]any, key string) {
			raw["suites"].(map[string]any)["snst"].(map[string]any)[key] = junk{}
		}},
		"holdPolicyKeys": {holdPolicyKeys, func(raw map[string]any, key string) {
			raw["hold_policy"].(map[string]any)["breakfix"] = map[string]any{key: junk{}}
		}},
	}
	for list, probe := range probes {
		if len(probe.keys) == 0 {
			t.Errorf("key list %s reads as empty; the probe table is stale", list)
		}
		for _, key := range probe.keys {
			t.Run(list+"/"+key, func(t *testing.T) {
				raw := handoffSpec()
				raw["hold_policy"] = coveredPolicy()
				probe.place(raw, key)
				_, err := parseTestSpec(raw)
				if err == nil {
					t.Fatalf("key %q from %s parsed with an unreadable value; the parse never reads it", key, list)
				}
				// the error must name the probed key itself: a probe that
				// trips a neighboring refusal proves nothing about its key,
				// so the match is token-bounded ("to" never matches inside
				// "to_role")
				named := regexp.MustCompile(`(^|\W)` + regexp.QuoteMeta(key) + `($|\W)`)
				if !named.MatchString(err.Error()) {
					t.Errorf("key %q from %s tripped %q, which does not name the key; the parse never reads it", key, list, err)
				}
			})
		}
	}
}

// two suites at two phases sharing one workflow would silently share one
// evidence set — the same disease the shared-suite refusal covers, one
// level down
func TestParsePipelineSpecRefusesSharedWorkflowAcrossPhases(t *testing.T) {
	raw := rootDict()
	raw["suites"].(map[string]any)["beta"] = map[string]any{"script_name": "st", "workflow_name": "snst"}
	raw["phases"].([]any)[1].(map[string]any)["suites"] = []any{"beta"}
	_, err := parseTestSpec(raw)
	if err == nil || !strings.Contains(err.Error(), "needs its validator to itself") {
		t.Errorf("err = %v, want the cross-phase shared workflow refused", err)
	}
}

// two independent chains would make a node's owed phase ambiguous, so the
// parse refuses the shape before any tick can walk it
func TestParsePipelineSpecRefusesMultipleEntryPhases(t *testing.T) {
	raw := map[string]any{
		"name": "e2e_touchless_pipeline",
		"suites": map[string]any{
			"a": map[string]any{"script_name": "st", "workflow_name": "a"},
			"b": map[string]any{"script_name": "st", "workflow_name": "b"},
		},
		"phases": []any{
			map[string]any{"name": "SNST", "role": "r1", "suites": []any{"a"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_pass": map[string]any{"to_role": "r1"}},
			map[string]any{"name": "MNST", "role": "r2", "suites": []any{"b"}, "grouping": map[string]any{"unit": "node"}, "launch": map[string]any{"unit": "node"}, "on_pass": map[string]any{"to_role": "r2"}},
		},
	}
	if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), "entry phases") {
		t.Fatalf("error = %v, want the two independent chains refused at load with the walk-root error", err)
	}
}

// a suite is one test dict; any other shape, including a list of test
// dicts, is refused at load
func TestParseSuiteShapes(t *testing.T) {
	entry := map[string]any{"script_name": "st", "workflow_name": "snst", "advisory_on_failure": true}
	got, err := parseSuite("e2e", "snst", entry)
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	want := suite{SuiteName: "snst", ScriptName: "st", WorkflowName: "snst", AdvisoryOnFailure: true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("suite = %+v, want %+v", got, want)
	}
	for _, raw := range []any{"st/snst", []any{entry}} {
		if _, err := parseSuite("e2e", "snst", raw); err == nil || !strings.Contains(err.Error(), "must be a test dict") {
			t.Errorf("raw = %#v: error = %v, want a suite that is not a dict refused", raw, err)
		}
	}
	if _, err := parseSuite("e2e", "snst", map[string]any{"script_name": "st"}); err == nil || !strings.Contains(err.Error(), "without workflow_name") {
		t.Errorf("error = %v, want a dict missing workflow_name refused", err)
	}
}

// a wrong-typed test name is its own named error, and legal names are
// stored trimmed: a stray space would mint a test no evidence row matches
func TestParseSuiteNameContracts(t *testing.T) {
	if _, err := parseSuite("e2e", "snst", map[string]any{"script_name": 42, "workflow_name": "snst"}); err == nil ||
		!strings.Contains(err.Error(), "script_name must be a string") {
		t.Errorf("error = %v, want the wrong-typed script_name named", err)
	}
	if _, err := parseSuite("e2e", "snst", map[string]any{"script_name": "st", "workflow_name": true}); err == nil ||
		!strings.Contains(err.Error(), "workflow_name must be a string") {
		t.Errorf("error = %v, want the wrong-typed workflow_name named", err)
	}
	test, err := parseSuite("e2e", "snst", map[string]any{"script_name": " st ", "workflow_name": " snst "})
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	if test.ScriptName != "st" || test.WorkflowName != "snst" {
		t.Errorf("suite = %+v, want the trimmed names stored", test)
	}
}

// a suite test's own tags are optional, parsed with the same trimmed,
// no-typo list contract as every other spec list
func TestParseSuiteTags(t *testing.T) {
	tagged, err := parseSuite("e2e", "wlst", map[string]any{"script_name": "st", "workflow_name": "with_tags", "tags": []any{" custom-workload "}})
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	if !slices.Equal(tagged.Tags, []string{"custom-workload"}) {
		t.Errorf("tags = %v, want the trimmed tag stored", tagged.Tags)
	}
	untagged, err := parseSuite("e2e", "wlst", map[string]any{"script_name": "st", "workflow_name": "without_tags"})
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	if len(untagged.Tags) != 0 {
		t.Errorf("tags = %v, want no tags for a test that declares none", untagged.Tags)
	}
	if _, err := parseSuite("e2e", "wlst", map[string]any{"script_name": "st", "workflow_name": "w", "tags": "custom-workload"}); err == nil || !strings.Contains(err.Error(), "tags must be a list of strings") {
		t.Errorf("error = %v, want a wrong-typed tags value refused as a load error", err)
	}
}

// Catalog entries share one dispatch-suite identity; individual invocations
// do not split the suite's verdict or its retry budget.
func TestParseSuiteInvocations(t *testing.T) {
	dispatch, err := parseSuite("e2e", "snst", map[string]any{"script_name": "st", "workflow_name": "dispatch", "invocations": []any{
		map[string]any{"test_entry_point": map[string]any{"reference": " fast-nccl:single_node ", "test_type": " SNST "}},
		map[string]any{"test_entry_point": map[string]any{"reference": "dcgm:diag_r3", "test_type": "SNST"}},
		map[string]any{"test_entry_point": map[string]any{"reference": "dcgm:diag_r3", "test_type": "SNST"}},
	}})
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	plain, err := parseSuite("e2e", "snst", map[string]any{"script_name": "st", "workflow_name": "plain"})
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	want := []specInvocation{
		{TestEntryPoint: v3.TestEntryPoint{Reference: "fast-nccl:single_node", TestType: "SNST"}},
		{TestEntryPoint: v3.TestEntryPoint{Reference: "dcgm:diag_r3", TestType: "SNST"}},
		// a repeated reference is kept: the contract allows one test under several bars
		{TestEntryPoint: v3.TestEntryPoint{Reference: "dcgm:diag_r3", TestType: "SNST"}},
	}
	if !reflect.DeepEqual(dispatch.Invocations, want) {
		t.Errorf("invocations = %+v, want %+v", dispatch.Invocations, want)
	}
	if dispatch.name() != `st/dispatch[phase="snst"]` {
		t.Errorf("name() = %q, want the dispatch suite's scoped identity", dispatch.name())
	}
	if len(plain.Invocations) != 0 {
		t.Errorf("invocations = %+v, want none for a test that declares none", plain.Invocations)
	}
}

func TestDispatchSuiteNamesNeedNoTagTransformation(t *testing.T) {
	for _, suiteName := range []string{"SMOKE", "two words", "x:y", "...", strings.Repeat("x", 123)} {
		t.Run(suiteName, func(t *testing.T) {
			entry := map[string]any{
				"script_name": "st", "workflow_name": "dispatch", "tags": []any{"suite:diagnostic"},
				"invocations": []any{map[string]any{"test_entry_point": map[string]any{"reference": "diag:smoke", "test_type": "smoke"}}},
			}
			test, err := parseSuite("pipe", suiteName, entry)
			if err != nil {
				t.Fatal(err)
			}
			if test.evidencePhaseName() != suiteName {
				t.Fatalf("suite = %+v, want unchanged suite %q", test, suiteName)
			}
		})
	}
}

func TestParseSuiteInvocationsRefusals(t *testing.T) {
	entry := func(invocations any) map[string]any {
		return map[string]any{"script_name": "st", "workflow_name": "dispatch", "invocations": invocations}
	}
	point := func(reference, testType any) map[string]any {
		return map[string]any{"test_entry_point": map[string]any{"reference": reference, "test_type": testType}}
	}
	tests := []struct {
		name string
		raw  map[string]any
		want string
	}{
		{"not a list", entry("fast-nccl:single_node"), "invocations must be a list"},
		{"empty list", entry([]any{}), "declares an empty invocations list"},
		{"non-dict invocation", entry([]any{"fast-nccl:single_node"}), "invocations[0] is not a dict"},
		// the dispatcher mints targets and invocation_id at launch, and
		// framework_options is not part of the spec yet
		{"targets declared", entry([]any{map[string]any{
			"test_entry_point": map[string]any{"reference": "r", "test_type": "SNST"},
			"targets":          []any{},
		}}), `unknown key "targets"`},
		{"invocation_id declared", entry([]any{map[string]any{
			"test_entry_point": map[string]any{"reference": "r", "test_type": "SNST"},
			"invocation_id":    "inv-1",
		}}), `unknown key "invocation_id"`},
		{"framework_options declared", entry([]any{map[string]any{
			"test_entry_point":  map[string]any{"reference": "r", "test_type": "SNST"},
			"framework_options": map[string]any{},
		}}), `unknown key "framework_options"`},
		{"missing test_entry_point", entry([]any{map[string]any{}}), "declares no test_entry_point"},
		{"non-dict test_entry_point", entry([]any{map[string]any{"test_entry_point": "r"}}), "test_entry_point must be a dict"},
		{"unknown test_entry_point key", entry([]any{map[string]any{"test_entry_point": map[string]any{
			"reference": "r", "test_type": "SNST", "version": "1",
		}}}), `unknown key "version"`},
		{"missing reference", entry([]any{map[string]any{"test_entry_point": map[string]any{"test_type": "SNST"}}}), "without reference"},
		{"blank reference", entry([]any{point("  ", "SNST")}), "without reference"},
		{"non-string reference", entry([]any{point(7, "SNST")}), "reference must be a string"},
		{"missing test_type", entry([]any{map[string]any{"test_entry_point": map[string]any{"reference": "r"}}}), "without test_type"},
		{"blank test_type", entry([]any{point("r", "  ")}), "without test_type"},
		{"non-string test_type", entry([]any{point("r", true)}), "test_type must be a string"},
		// the position names the broken entry, since an invocation has no name until it parses
		{"error names the entry's position", entry([]any{point("r", "SNST"), point("", "SNST")}), "invocations[1] carries a test_entry_point without reference"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseSuite("e2e", "snst", tt.raw)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

// criteria travel down in a dispatch, so they carry the request half of the
// 3.0.0 criterion: a named metric and a bar, never a measurement
func TestParseSuiteInvocationCriteria(t *testing.T) {
	test, err := parseSuite("e2e", "snst", map[string]any{"script_name": "st", "workflow_name": "dispatch", "invocations": []any{
		map[string]any{
			"test_entry_point": map[string]any{"reference": "fast-nccl:single_node", "test_type": "SNST"},
			"criteria": []any{
				map[string]any{
					"criterion_id": " nccl.algbw.floor.v1 ", "metric_name": " algbw ", "operation": "GE", "limit": 240,
					"level": "BLOCKING", "source": "hardware_owner", "version": "v1.3.0",
				},
				map[string]any{"criterion_id": "fabric.ok", "metric_name": "fabric_ok", "operation": "EQ", "limit": true},
				map[string]any{"criterion_id": "temp.band", "metric_name": "gpu_temp", "operation": "IN", "min": 20, "max": 85.5},
			},
		},
		map[string]any{"test_entry_point": map[string]any{"reference": "dcgm:diag_r3", "test_type": "SNST"}},
	}})
	if err != nil {
		t.Fatalf("parseSuite: %v", err)
	}
	minTemp, maxTemp := 20.0, 85.5
	want := []v3.Criterion{
		{
			CriterionID: "nccl.algbw.floor.v1", MetricName: "algbw", Operation: "GE", Limit: 240.0,
			Level: "BLOCKING", Source: "hardware_owner", Version: "v1.3.0",
		},
		{CriterionID: "fabric.ok", MetricName: "fabric_ok", Operation: "EQ", Limit: true},
		{CriterionID: "temp.band", MetricName: "gpu_temp", Operation: "IN", Min: &minTemp, Max: &maxTemp},
	}
	if got := test.Invocations[0].Criteria; !reflect.DeepEqual(got, want) {
		t.Errorf("criteria = %+v, want %+v", got, want)
	}
	if got := test.Invocations[1].Criteria; got != nil {
		t.Errorf("criteria = %+v, want none for an invocation that declares none", got)
	}
}

func TestParseSuiteInvocationCriteriaRefusals(t *testing.T) {
	withCriteria := func(criteria any) map[string]any {
		return map[string]any{"script_name": "st", "workflow_name": "dispatch", "invocations": []any{
			map[string]any{
				"test_entry_point": map[string]any{"reference": "r", "test_type": "SNST"},
				"criteria":         criteria,
			},
		}}
	}
	criterion := func(overrides map[string]any) []any {
		base := map[string]any{"criterion_id": "c", "metric_name": "m", "operation": "GE", "limit": 1}
		for key, value := range overrides {
			if value == nil {
				delete(base, key)
				continue
			}
			base[key] = value
		}
		return []any{base}
	}
	tests := []struct {
		name string
		raw  map[string]any
		want string
	}{
		{"not a list", withCriteria("c"), "criteria must be a list of dicts"},
		{"empty list", withCriteria([]any{}), "declares an empty criteria list"},
		{"non-dict criterion", withCriteria([]any{"c"}), "criteria[0] is not a dict"},
		// a measurement or a resolved bar only ever travels back up in a record
		{"metric declared", withCriteria(criterion(map[string]any{"metric": map[string]any{}})), `unknown key "metric"`},
		{"resolved_from declared", withCriteria(criterion(map[string]any{"resolved_from": "DISPATCH"})), `unknown key "resolved_from"`},
		{"missing criterion_id", withCriteria(criterion(map[string]any{"criterion_id": nil})), "without criterion_id"},
		{"blank criterion_id", withCriteria(criterion(map[string]any{"criterion_id": " "})), "without criterion_id"},
		{"non-string criterion_id", withCriteria(criterion(map[string]any{"criterion_id": 7})), "criterion_id must be a string"},
		{"missing metric_name", withCriteria(criterion(map[string]any{"metric_name": nil})), "without metric_name"},
		{"missing operation", withCriteria(criterion(map[string]any{"operation": nil})), "without operation"},
		{"unknown operation", withCriteria(criterion(map[string]any{"operation": "GTE"})), `unknown operation "GTE"`},
		{"unknown level", withCriteria(criterion(map[string]any{"level": "FATAL"})), `unknown level "FATAL"`},
		{"non-string source", withCriteria(criterion(map[string]any{"source": 1})), "source must be a string"},
		{"ordered without limit", withCriteria(criterion(map[string]any{"limit": nil})), "GE requires limit"},
		{"ordered with non-numeric limit", withCriteria(criterion(map[string]any{"limit": "240"})), "GE requires a numeric limit"},
		{"ordered with NaN limit", withCriteria(criterion(map[string]any{"limit": math.NaN()})), "limit must be a finite number"},
		{"ordered with positive infinite limit", withCriteria(criterion(map[string]any{"limit": math.Inf(1)})), "limit must be a finite number"},
		{"ordered with negative infinite limit", withCriteria(criterion(map[string]any{"limit": math.Inf(-1)})), "limit must be a finite number"},
		{"ordered with range bound", withCriteria(criterion(map[string]any{"min": 1})), "GE takes no min or max"},
		{"equality without limit", withCriteria(criterion(map[string]any{"operation": "EQ", "limit": nil})), "EQ requires limit"},
		{"equality with list limit", withCriteria(criterion(map[string]any{"operation": "NE", "limit": []any{1}})), "NE limit must be a number, string or bool"},
		{"equality with NaN limit", withCriteria(criterion(map[string]any{"operation": "EQ", "limit": math.NaN()})), "limit must be a finite number"},
		{"equality with positive infinite limit", withCriteria(criterion(map[string]any{"operation": "EQ", "limit": math.Inf(1)})), "limit must be a finite number"},
		{"inequality with negative infinite limit", withCriteria(criterion(map[string]any{"operation": "NE", "limit": math.Inf(-1)})), "limit must be a finite number"},
		{"equality with range bound", withCriteria(criterion(map[string]any{"operation": "EQ", "max": 1})), "EQ takes no min or max"},
		{"range without max", withCriteria(criterion(map[string]any{"operation": "IN", "limit": nil, "min": 1})), "IN requires min and max"},
		{"range with limit", withCriteria(criterion(map[string]any{"operation": "OUT", "min": 1, "max": 2})), "OUT takes no limit"},
		{"range with non-numeric bound", withCriteria(criterion(map[string]any{"operation": "IN", "limit": nil, "min": "1", "max": 2})), "min must be a number"},
		{"range with NaN min", withCriteria(criterion(map[string]any{"operation": "IN", "limit": nil, "min": math.NaN(), "max": 2})), "min must be a finite number"},
		{"range with positive infinite min", withCriteria(criterion(map[string]any{"operation": "OUT", "limit": nil, "min": math.Inf(1), "max": 2})), "min must be a finite number"},
		{"range with negative infinite min", withCriteria(criterion(map[string]any{"operation": "IN", "limit": nil, "min": math.Inf(-1), "max": 2})), "min must be a finite number"},
		{"range with NaN max", withCriteria(criterion(map[string]any{"operation": "OUT", "limit": nil, "min": 1, "max": math.NaN()})), "max must be a finite number"},
		{"range with positive infinite max", withCriteria(criterion(map[string]any{"operation": "IN", "limit": nil, "min": 1, "max": math.Inf(1)})), "max must be a finite number"},
		{"range with negative infinite max", withCriteria(criterion(map[string]any{"operation": "OUT", "limit": nil, "min": 1, "max": math.Inf(-1)})), "max must be a finite number"},
		{"inside reversed range", withCriteria(criterion(map[string]any{"operation": "IN", "limit": nil, "min": 2, "max": 1})), "min must be less than or equal to max"},
		{"outside reversed range", withCriteria(criterion(map[string]any{"operation": "OUT", "limit": nil, "min": 2, "max": 1})), "min must be less than or equal to max"},
		{"duplicate criterion_id", withCriteria([]any{
			map[string]any{"criterion_id": "c", "metric_name": "m", "operation": "GE", "limit": 1},
			map[string]any{"criterion_id": " c ", "metric_name": "other", "operation": "LE", "limit": 9},
		}), `criteria[1]: criteria lists criterion_id "c" twice`},
		// the position names the broken entry, since a criterion has no name until it parses
		{"error names the position", withCriteria([]any{
			map[string]any{"criterion_id": "c", "metric_name": "m", "operation": "GE", "limit": 1},
			map[string]any{"criterion_id": "d", "operation": "GE", "limit": 1},
		}), "invocations[0] criteria[1] carries a criterion without metric_name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseSuite("e2e", "snst", tt.raw)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestParseSuiteInvocationCriterionThresholdValues(t *testing.T) {
	zero, one := 0.0, 1.0
	tests := []struct {
		name       string
		operation  string
		thresholds map[string]any
		limit      any
		min        *float64
		max        *float64
	}{
		{name: "ordered zero", operation: "GE", thresholds: map[string]any{"limit": int64(0)}, limit: 0.0},
		{name: "equal zero", operation: "EQ", thresholds: map[string]any{"limit": 0}, limit: 0.0},
		{name: "unequal zero", operation: "NE", thresholds: map[string]any{"limit": 0.0}, limit: 0.0},
		{name: "equal false", operation: "EQ", thresholds: map[string]any{"limit": false}, limit: false},
		{name: "unequal true", operation: "NE", thresholds: map[string]any{"limit": true}, limit: true},
		{name: "equal empty string", operation: "EQ", thresholds: map[string]any{"limit": ""}, limit: ""},
		{name: "unequal string", operation: "NE", thresholds: map[string]any{"limit": "ready"}, limit: "ready"},
		{name: "inside equal zero bounds", operation: "IN", thresholds: map[string]any{"min": 0, "max": int64(0)}, min: &zero, max: &zero},
		{name: "outside equal bounds", operation: "OUT", thresholds: map[string]any{"min": 1.0, "max": 1}, min: &one, max: &one},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			criterion := map[string]any{"criterion_id": "c", "metric_name": "m", "operation": tt.operation}
			for key, value := range tt.thresholds {
				criterion[key] = value
			}
			test, err := parseSuite("e2e", "snst", map[string]any{"script_name": "st", "workflow_name": "dispatch", "invocations": []any{
				map[string]any{
					"test_entry_point": map[string]any{"reference": "r", "test_type": "SNST"},
					"criteria":         []any{criterion},
				},
			}})
			if err != nil {
				t.Fatalf("parseSuite: %v", err)
			}
			want := []v3.Criterion{{CriterionID: "c", MetricName: "m", Operation: tt.operation, Limit: tt.limit, Min: tt.min, Max: tt.max}}
			if got := test.Invocations[0].Criteria; !reflect.DeepEqual(got, want) {
				t.Errorf("criteria = %+v, want %+v", got, want)
			}
		})
	}
}

func TestResetPhasesFromSpec(t *testing.T) {
	raw := rootDict()
	phases := raw["phases"].([]any)
	phases[0], phases[1] = phases[1], phases[0]
	got, err := ResetPhasesFromSpec(raw, "SNST")
	if err != nil || len(got) != 2 || got[0].Phase != "SNST" || got[1].Phase != "MNST" || len(got[0].Tests) == 0 {
		t.Fatalf("reset chain = %+v, err = %v", got, err)
	}
	if _, err := ResetPhasesFromSpec(raw, "MISSING"); err == nil {
		t.Fatal("accepted missing phase")
	}
}

func TestPhaseRestartSharedValidator(t *testing.T) {
	raw := rootDict()
	suites := raw["suites"].(map[string]any)
	for _, name := range []string{"snst", "mnst"} {
		wf := "dispatch"
		if name == "mnst" {
			wf = "screen_test_dispatch"
		}
		suites[name] = map[string]any{"script_name": "test.star", "workflow_name": wf, "invocations": []any{map[string]any{"test_entry_point": map[string]any{"reference": "diag:smoke", "test_type": "SNST"}}}}
	}
	got, err := ResetPhasesFromSpec(raw, "MNST")
	if err != nil || len(got) != 1 || len(got[0].Tests) != 1 || got[0].Tests[0] != (pipeline.ResetTest{ScriptName: "test.star", WorkflowName: "screen_test_dispatch", SuiteName: "mnst"}) {
		t.Fatalf("shared dispatch cutoff: %+v, %v", got, err)
	}
	delete(suites["snst"].(map[string]any), "invocations")
	if _, err := ResetPhasesFromSpec(raw, "MNST"); err == nil {
		t.Fatal("accepted ambiguous unscoped validator")
	}
}
