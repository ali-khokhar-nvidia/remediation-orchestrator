// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"testing"
)

func TestRegisteredPhasesAreScopeSpecific(t *testing.T) {
	live := TouchlessPipelineScope()

	phases, err := RegisteredPhases(live)
	if err != nil {
		t.Fatalf("RegisteredPhases(live): %v", err)
	}
	if len(phases) == 0 {
		t.Fatal("live scope has no registered phases")
	}
}

// An unregistered scope is an error, not an empty set. An empty set would make every
// phase check vacuously pass for any script that is not in the catalog.
func TestUnregisteredScopeIsAnError(t *testing.T) {
	unregistered := PipelineScope{ScriptName: "not_a_pipeline.star", EntrypointName: "main"}

	if _, err := RegisteredPhases(unregistered); err == nil {
		t.Fatal("RegisteredPhases on an unregistered scope should error")
	}
}

func TestEveryRegisteredPhaseCarriesAScopeLevel(t *testing.T) {
	for _, pipeline := range RegisteredPipelines() {
		phases, err := RegisteredPhases(pipeline.Scope)
		if err != nil {
			t.Fatalf("RegisteredPhases(%s): %v", pipeline.ID, err)
		}
		for _, phase := range phases {
			if phase.ScopeLevel == "" {
				t.Errorf("%s phase %s has no scope level", pipeline.ID, phase.Name)
			}
			if phase.Label == "" {
				t.Errorf("%s phase %s has no display label", pipeline.ID, phase.Name)
			}
		}
	}
}

func TestPhaseTypeValidIsTokenWellFormednessOnly(t *testing.T) {
	tests := []struct {
		name  string
		phase PhaseType
		want  bool
	}{
		{"registered non-enum phase", PhaseFastInDomain, true},
		{"empty string", PhaseType(""), false},
		{"lowercase token", PhaseType("fast_in_domain"), false},
		{"token with space", PhaseType("FAST IN DOMAIN"), false},
		{"well-formed unregistered token", PhaseType("SOME_FUTURE_PHASE"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.phase.Valid(); got != tt.want {
				t.Errorf("PhaseType(%q).Valid() = %v, want %v", tt.phase, got, tt.want)
			}
		})
	}
}

// A duplicate phase name within one scope's registered list would let the last entry
// silently shadow the earlier one in any lookup keyed by phase name -- nothing else
// catches this since the registry is a plain slice, not a map.
func TestNoScopeRegistersADuplicatePhaseName(t *testing.T) {
	for _, pipeline := range RegisteredPipelines() {
		phases, err := RegisteredPhases(pipeline.Scope)
		if err != nil {
			t.Fatalf("RegisteredPhases(%s): %v", pipeline.ID, err)
		}
		seen := make(map[PhaseType]bool, len(phases))
		for _, phase := range phases {
			if seen[phase.Name] {
				t.Errorf("%s registers phase %s more than once", pipeline.ID, phase.Name)
			}
			seen[phase.Name] = true
		}
	}
}

// ColorToken values are passed directly as the nve-badge color attribute, a closed
// enum. A registry entry with a color outside that enum silently renders wrong (or
// falls back to the component's own default) rather than failing anywhere visible,
// so this must be verified here rather than left to whichever page eventually
// renders it.
func TestRegisteredPhaseColorTokensAreValidNVEBadgeColors(t *testing.T) {
	// Mirrors nve-badge's `color` attribute enum -- update if that enum changes.
	validColors := map[string]bool{
		"red-cardinal": true, "gray-slate": true, "gray-denim": true, "blue-indigo": true,
		"blue-cobalt": true, "blue-sky": true, "teal-cyan": true, "green-mint": true,
		"teal-seafoam": true, "green-grass": true, "yellow-amber": true, "orange-pumpkin": true,
		"red-tomato": true, "pink-magenta": true, "purple-plum": true, "purple-violet": true,
		"purple-lavender": true, "pink-rose": true, "green-jade": true, "lime-pear": true,
		"yellow-nova": true, "brand-green": true,
	}
	for _, pipeline := range RegisteredPipelines() {
		phases, err := RegisteredPhases(pipeline.Scope)
		if err != nil {
			t.Fatalf("RegisteredPhases(%s): %v", pipeline.ID, err)
		}
		for _, phase := range phases {
			if !validColors[phase.ColorToken] {
				t.Errorf("%s phase %s has invalid ColorToken %q", pipeline.ID, phase.Name, phase.ColorToken)
			}
		}
	}
}

// a color names one phase within a pipeline, so the UI can tell them apart
func TestRegisteredPhaseColorTokensAreUniquePerPipeline(t *testing.T) {
	for _, registered := range RegisteredPipelines() {
		phases, err := RegisteredPhases(registered.Scope)
		if err != nil {
			t.Fatalf("RegisteredPhases(%s): %v", registered.ID, err)
		}
		owner := map[string]PhaseType{}
		for _, phase := range phases {
			if phase.Name == PhaseNone {
				continue
			}
			if first, taken := owner[phase.ColorToken]; taken {
				t.Errorf("pipeline %s: %s and %s share color %q", registered.ID, first, phase.Name, phase.ColorToken)
			}
			owner[phase.ColorToken] = phase.Name
		}
	}
}
