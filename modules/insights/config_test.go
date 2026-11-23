// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
)

func TestInitDefaultsAddsNoDeploymentPolicy(t *testing.T) {
	cfg := ModuleConfig{}
	cfg.InitDefaults()
	first := cfg
	cfg.InitDefaults()
	if !reflect.DeepEqual(first, cfg) {
		t.Fatal("InitDefaults is not idempotent")
	}
	if len(cfg.UnattendanceRules) != 0 || len(cfg.AllowedSlurmReasonTags) != 0 || !reflect.DeepEqual(cfg.AutomationPolicy, AutomationPolicy{}) {
		t.Errorf("empty config gained automation policy: %+v", cfg)
	}
	if want := (DomainPolicy{HostnameLike: "%", GroupPart: 1}); cfg.DomainPolicy != want {
		t.Errorf("DomainPolicy = %+v, want %+v", cfg.DomainPolicy, want)
	}
	if cfg.IntervalSecs != 300 || cfg.DashboardConfig.OverdueProviderThresholdHours != 336 || cfg.NodeRoutedConfig.QueryWindowHours != 12 || cfg.NodeRoutedConfig.TimeoutHours != 6 {
		t.Errorf("operational defaults changed: %+v", cfg)
	}
}

func TestNodeRoutedTimeoutStaysInsideTheQueryWindow(t *testing.T) {
	for _, tc := range []struct {
		name            string
		window, timeout int
		want            int
	}{
		{name: "default timeout inside the default window", want: 6},
		{name: "default timeout capped by a short window", window: 2, want: 2},
		{name: "explicit timeout capped by the window", window: 4, timeout: 9, want: 4},
		{name: "explicit timeout inside the window", window: 8, timeout: 3, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nc := NodeRoutedConfig{QueryWindowHours: tc.window, TimeoutHours: tc.timeout}
			nc.SetDefaults()
			if nc.TimeoutHours != tc.want {
				t.Fatalf("TimeoutHours = %d, want %d", nc.TimeoutHours, tc.want)
			}
		})
	}
}

func TestReasonEligibility(t *testing.T) {
	for _, tt := range []struct {
		name         string
		cfg          *ModuleConfig
		reason       string
		wantEligible bool
		wantMarker   bool
	}{
		{name: "no config", cfg: nil, reason: "[OPS] demo", wantEligible: true},
		{name: "empty policy", cfg: &ModuleConfig{}, reason: "[OPS] demo", wantEligible: true},
		{name: "excluded prefix", cfg: &ModuleConfig{AutomationPolicy: AutomationPolicy{ExcludedReasonPrefixes: []string{"[OPS]"}}}, reason: "[OPS] demo", wantEligible: false},
		{name: "excluded prefix only at start", cfg: &ModuleConfig{AutomationPolicy: AutomationPolicy{ExcludedReasonPrefixes: []string{"[OPS]"}}}, reason: "demo [OPS]", wantEligible: true},
		{name: "allowed tags accept untagged", cfg: &ModuleConfig{AllowedSlurmReasonTags: []string{"AUTO"}}, reason: "demo", wantEligible: true},
		{
			name:         "allowed_slurm_reason_tags with marker policy",
			cfg:          &ModuleConfig{AllowedSlurmReasonTags: []string{"AUTO", "OPS"}, AutomationPolicy: AutomationPolicy{ReasonMarkers: []string{"[AUTO]"}}},
			reason:       "[OPS] [AUTO] demo",
			wantEligible: true,
			wantMarker:   true,
		},
		{
			name:         "allowed tags reject others",
			cfg:          &ModuleConfig{AllowedSlurmReasonTags: []string{"AUTO", "OPS"}, AutomationPolicy: AutomationPolicy{ReasonMarkers: []string{"[AUTO]"}}},
			reason:       "[AUTO] [HOLD] demo",
			wantEligible: false,
			wantMarker:   true,
		},
		{
			name:         "allowed tags take precedence over exclusions",
			cfg:          &ModuleConfig{AllowedSlurmReasonTags: []string{"OPS"}, AutomationPolicy: AutomationPolicy{ExcludedReasonPrefixes: []string{"[OPS]"}}},
			reason:       "[OPS] demo",
			wantEligible: true,
		},
		{name: "marker anywhere in reason", cfg: &ModuleConfig{AutomationPolicy: AutomationPolicy{ReasonMarkers: []string{"[AUTO]", "[CHECK]"}}}, reason: "demo [CHECK]", wantEligible: true, wantMarker: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mod := &Module{cfg: tt.cfg}
			if got := mod.reasonEligible(tt.reason); got != tt.wantEligible {
				t.Errorf("reasonEligible(%q) = %v, want %v", tt.reason, got, tt.wantEligible)
			}
			if got := mod.hasReasonMarker(tt.reason); got != tt.wantMarker {
				t.Errorf("hasReasonMarker(%q) = %v, want %v", tt.reason, got, tt.wantMarker)
			}
		})
	}
}

func TestEmptyPolicyIrregularities(t *testing.T) {
	old := time.Now().Add(-4 * time.Hour)
	mod := &Module{cfg: &ModuleConfig{}}
	for _, reason := range []string{"[OPS] demo", "[AUTO] demo", ""} {
		nodes := []*slurm.Node{{NodeID: "demo", Reason: reason, ScontrolState: []string{"DOWN"}, LastBusyAt: old, ReasonChangedAt: old}}
		got := mod.checkAllHostsForIrregularities(t.Context(), nodes, nil, nil)
		if len(got) != 1 || got[0].ClassificationPath != "irregular.broken.NOT_PICKED_UP.no_reason_policy" {
			t.Errorf("reason %q: irregularities = %+v", reason, got)
		}
	}
	nodes := []*slurm.Node{{NodeID: "demo", Reason: "[AUTO] demo", ScontrolState: []string{"ALLOCATED"}, LastBusyAt: old}}
	if got := mod.checkAllHostsForIrregularities(t.Context(), nodes, nil, nil); len(got) != 0 {
		t.Errorf("empty policy flagged a residual marker: %+v", got)
	}
}

func TestMarkerChecksFollowPolicy(t *testing.T) {
	entered := []*history.NodeHistory{{ClusterID: "demo", Hostname: "broken", EventType: history.ENTERED_BREAKFIX, OccurredAt: time.Now().Add(-30 * time.Minute)}}
	classify := func(markers []string, node *slurm.Node, breakfixes map[int][]*history.NodeHistory) string {
		mod := &Module{cfg: &ModuleConfig{AutomationPolicy: AutomationPolicy{ReasonMarkers: markers}}}
		got := mod.checkAllHostsForIrregularities(t.Context(), []*slurm.Node{node}, breakfixes, nil)
		if len(got) == 0 {
			return ""
		}
		return got[0].Irregularity
	}
	broken := func(reason string) *slurm.Node {
		return &slurm.Node{ClusterID: "demo", NodeID: "broken", ScontrolState: []string{"DOWN"}, Reason: reason}
	}
	idle := func(reason string) *slurm.Node {
		return &slurm.Node{ClusterID: "demo", NodeID: "idle", ScontrolState: []string{"ALLOCATED"}, Reason: reason, LastBusyAt: time.Now()}
	}

	for _, tt := range []struct {
		name       string
		markers    []string
		node       *slurm.Node
		breakfixes map[int][]*history.NodeHistory
		want       string
	}{
		{name: "no markers: broken node without marker", node: broken("demo"), breakfixes: map[int][]*history.NodeHistory{1: entered}},
		{name: "no markers: idle node with marker text", node: idle("[AUTO] demo")},
		{name: "custom marker missing on broken node", markers: []string{"[AUTO]"}, node: broken("demo"), breakfixes: map[int][]*history.NodeHistory{1: entered}, want: "NO_REASON_TAG"},
		{name: "custom marker present on broken node", markers: []string{"[AUTO]"}, node: broken("[AUTO] demo"), breakfixes: map[int][]*history.NodeHistory{1: entered}},
		{name: "custom marker left on idle node", markers: []string{"[AUTO]"}, node: idle("[AUTO] demo"), want: "RESIDUAL_REASON_TAG"},
		{name: "other marker on idle node", markers: []string{"[AUTO]"}, node: idle("[A] demo")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := classify(tt.markers, tt.node, tt.breakfixes); got != tt.want {
				t.Errorf("irregularity = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPolicyValidation(t *testing.T) {
	for _, cfg := range []ModuleConfig{
		{AutomationPolicy: AutomationPolicy{ReasonMarkers: []string{""}}},
		{AutomationPolicy: AutomationPolicy{ExcludedReasonPrefixes: []string{""}}},
		{DomainPolicy: DomainPolicy{GroupPart: -1}},
		{DomainPolicy: DomainPolicy{UnavailableStatePattern: "("}},
		{DomainPolicy: DomainPolicy{UnavailableReservationPattern: "[oos"}},
	} {
		cfg.InitDefaults()
		if err := cfg.Validate(); err == nil {
			t.Errorf("invalid policy accepted: %+v", cfg)
		}
	}
	valid := ModuleConfig{DomainPolicy: DomainPolicy{GroupDelimiter: "-", UnavailableStatePattern: "(DOWN|DRAIN|MAINT|FUTURE)", UnavailableReservationPattern: "(oos|cspu)"}}
	valid.InitDefaults()
	if err := valid.Validate(); err != nil {
		t.Errorf("deployed domain policy rejected: %v", err)
	}
}

func TestIrregularityDetailsMarkerStep(t *testing.T) {
	for _, tt := range []struct {
		name    string
		markers []string
		want    string
	}{
		{name: "bracketed marker", markers: []string{"[AUTO]", "[CHECK]"}, want: `slurm.add_tag_to_drain_reason("{{.Hostname}}", "AUTO", "In automation")`},
		{name: "no markers", markers: nil},
		{name: "marker that is not a tag", markers: []string{"automated"}},
		{name: "marker with two tags", markers: []string{"[A][B]"}},
		{name: "empty tag", markers: []string{"[]"}},
		{name: "lowercase tag", markers: []string{"[auto]"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mod := &Module{cfg: &ModuleConfig{AutomationPolicy: AutomationPolicy{ReasonMarkers: tt.markers}}}
			steps := mod.irregularityDetails()[IrregularityNoReasonTag].RemediationSteps
			if tt.want == "" {
				if len(steps) != 0 {
					t.Errorf("steps = %+v, want none", steps)
				}
				return
			}
			if len(steps) != 1 || steps[0].Template != tt.want {
				t.Errorf("steps = %+v, want template %s", steps, tt.want)
			}
		})
	}
	for _, info := range IrregularityDetails {
		if len(info.RemediationSteps) > 0 && strings.Contains(info.RemediationSteps[0].Template, "add_tag_to_drain_reason") {
			t.Errorf("shared IrregularityDetails carries a deployment marker step: %+v", info)
		}
	}
}
