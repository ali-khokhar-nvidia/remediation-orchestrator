// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// This file defines the phase registry the operator views still read: which phases
// each cataloged pipeline scope runs, in order, with their display metadata. The
// store validates phases against the pipeline's registered spec instead
package pipeline

import (
	"strings"
)

// ScopeLevel is the unit a phase groups nodes by. It determines the scope level a
// threshold override is filed at, and the level a rollup reports.
type ScopeLevel string

const (
	ScopeLevelRack   ScopeLevel = "rack"
	ScopeLevelDomain ScopeLevel = "domain"
)

// RegisteredPhase is one phase in one pipeline's ordered phase set.
type RegisteredPhase struct {
	Name       PhaseType
	Label      string
	ColorToken string
	// ScopeLevel is the unit this phase groups nodes by. A threshold override's
	// stored scope level derives from it at write time.
	ScopeLevel ScopeLevel
}

// RegisteredPhases returns the ordered phase set for scope. An unregistered scope is
// an error rather than an empty set: an empty set would make every phase check
// vacuously pass for a script outside the catalog.
func RegisteredPhases(scope PipelineScope) ([]RegisteredPhase, error) {
	phases, ok := registeredPhasesByScope()[scope]
	if !ok {
		return nil, validateRegisteredPipelineScope(scope)
	}
	return phases, nil
}

// NormalizePhaseToken canonicalizes a phase name arriving from outside Go -- a
// Starlark argument, a query parameter, a stored row. It deliberately does not
// consult the registry (normalized at the boundary, validated in the store once
// scope is known).
func NormalizePhaseToken(raw string) PhaseType {
	return PhaseType(strings.ToUpper(strings.TrimSpace(raw)))
}

func registeredPhasesByScope() map[PipelineScope][]RegisteredPhase {
	return map[PipelineScope][]RegisteredPhase{
		TouchlessPipelineScope():     livePipelinePhases(),
		TouchlessPipelineSpecScope(): specPipelinePhases(),
	}
}

func livePipelinePhases() []RegisteredPhase {
	return []RegisteredPhase{
		{
			Name:       PhaseSNST,
			Label:      "SNST",
			ColorToken: "blue-cobalt",
			ScopeLevel: ScopeLevelDomain,
		},
		{
			Name:       PhaseMNST,
			Label:      "MNST",
			ColorToken: "purple-violet",
			ScopeLevel: ScopeLevelDomain,
		},
		{
			Name:       PhaseMRST,
			Label:      "MRST",
			ColorToken: "teal-cyan",
			ScopeLevel: ScopeLevelDomain,
		},
		{
			Name:       PhaseWLST,
			Label:      "WLST",
			ColorToken: "green-grass",
			ScopeLevel: ScopeLevelDomain,
		},
	}
}

// specPipelinePhases is the spec-driven pipeline's catalog
func specPipelinePhases() []RegisteredPhase {
	return []RegisteredPhase{
		{Name: PhaseSNST, Label: "SNST", ColorToken: "blue-cobalt", ScopeLevel: ScopeLevelDomain},
		{Name: PhaseFastInRack, Label: "FAST_IN_RACK", ColorToken: "orange-pumpkin", ScopeLevel: ScopeLevelRack},
		{Name: PhaseMNST, Label: "MNST", ColorToken: "purple-violet", ScopeLevel: ScopeLevelDomain},
		{Name: PhaseMRST, Label: "MRST", ColorToken: "teal-cyan", ScopeLevel: ScopeLevelDomain},
		{Name: PhaseFastInDomain, Label: "FAST_IN_DOMAIN", ColorToken: "blue-sky", ScopeLevel: ScopeLevelDomain},
		{Name: PhaseFastCrossDomain, Label: "FAST_CROSS_DOMAIN", ColorToken: "teal-seafoam", ScopeLevel: ScopeLevelDomain},
		{Name: PhaseWLST, Label: "WLST", ColorToken: "green-grass", ScopeLevel: ScopeLevelDomain},
	}
}
