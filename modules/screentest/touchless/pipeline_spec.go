// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The loaded spec's tick-time queries; load-time derivation and
// validation stay with the parse and the graph
package touchless

import (
	"fmt"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// pipelineSpec is the loaded, validated whole: the root identity and the
// phases with their suites and graph already resolved. What loading
// derives from the phase list — each phase's prerequisite and successor
// role, and the role records — is resolved here once.
//
// Spec vocabulary:
//
//	testing role: a role some phase runs in; its occupants are the pipeline's to judge
//	failure destination: an on_fail target; hold_policy classes each one awaited (groups hold
//	  for the occupant, bounded by wait_seconds) or unhealthy ("never": its occupants owe
//	  their groups nothing and record so)
//	graduation target: a terminal to_role no phase runs in; passing the terminal phase graduates a node there
//	handoff role: a failure destination or a graduation target; its occupants belong to the receiving owner
//	grouping.unit: who is judged together (node, domain); they wait, hold and rerun as one
//	launch.unit: who is dispatched together in one run; never finer than grouping.unit
//	launch.mode: available launches whoever can run, all_or_nothing the whole cohort or none
//	launch.combine: N dispatches launch units N at a time; omitted, each dispatches alone
//	prerequisite phase / next-phase role: the upstream phase on the passing edge, and the role that edge lands in
//
// A node exits the pipeline two ways: graduated, by passing the terminal
// phase (into a graduation target, or finishing in place), or unhealthy, by
// failing at cap into a "never" failure destination. An awaited failure
// destination is not an exit — the node is expected back within wait_seconds
type pipelineSpec struct {
	// Name is the spec-declared pipeline label; parse errors carry it. The
	// pipeline's identity for every scoped read and write is the registered
	// workflow the tick runs in, not this label
	Name string
	// roles is each spec role's whole record, one entry per role, so a reader
	// never joins parallel maps to learn what a role means. Derived once at
	// load: deriveRoles classes the testing roles and graduation targets,
	// and parseHoldPolicy classes each failure destination from its own
	// entry. Unexported so roleFor stays the one door for judgments; the
	// loaders write it directly because absence is their normal control flow
	roles  map[string]role
	Phases []phaseSpec
	// bindings is the parsed bindings section: role placements and the
	// knobs the platform wrappers built over them read
	bindings pipelineBindings
	// encoded is the raw dict as the pipeline registry records it
	encoded []byte
}

// roleFor is the one door to a role's record: judging an undeclared name on
// a zero record would silently wait for nobody
func (s *pipelineSpec) roleFor(name string) (role, error) {
	record, declared := s.roles[name]
	if !declared {
		return role{}, fmt.Errorf("role %q is neither a phase's testing role nor a declared handoff; refusing a producer bug", name)
	}
	return record, nil
}

// phaseByName returns the named phase; the error names the spec's phases so a
// misspelled engine argument is diagnosable from the message alone
func (s *pipelineSpec) phaseByName(name pipeline.PhaseType) (phaseSpec, error) {
	for _, phase := range s.Phases {
		if phase.Name == name {
			return phase, nil
		}
	}
	known := make([]string, 0, len(s.Phases))
	for _, phase := range s.Phases {
		known = append(known, string(phase.Name))
	}
	return phaseSpec{}, fmt.Errorf("spec %s declares no phase %q; phases: %s", s.Name, name, strings.Join(known, ", "))
}

// prerequisiteOf returns the phase owed by the given one, or nil for an
// entry phase. Loading already refused multi-prerequisite shapes
func (s *pipelineSpec) prerequisiteOf(phase phaseSpec) (*phaseSpec, error) {
	if phase.PrerequisitePhase == "" {
		return nil, nil
	}
	prerequisite, err := s.phaseByName(phase.PrerequisitePhase)
	if err != nil {
		return nil, err
	}
	return &prerequisite, nil
}

// entryPhase is where the evidence walk starts: the one phase nothing
// graduates into. Specs with several independent chains would make a node's
// owed phase ambiguous, so the walk refuses them until a spec needs one
func (s *pipelineSpec) entryPhase() (phaseSpec, error) {
	entries := make([]phaseSpec, 0, 1)
	for _, phase := range s.Phases {
		if phase.PrerequisitePhase == "" {
			entries = append(entries, phase)
		}
	}
	if len(entries) != 1 {
		names := make([]string, 0, len(entries))
		for _, phase := range entries {
			names = append(names, string(phase.Name))
		}
		return phaseSpec{}, fmt.Errorf("spec %s has %d entry phases (%s); a node's owed phase needs exactly one walk root", s.Name, len(entries), strings.Join(names, ", "))
	}
	return entries[0], nil
}

// phaseAdvancesTo reports whether walking the declared passing edges from
// one phase reaches another — the spec's own order, used to tell a record
// restating superseded history from one stating news
func (s *pipelineSpec) phaseAdvancesTo(from, to pipeline.PhaseType) bool {
	if from == to {
		return false
	}
	// bounded by the phase count: the graph was validated acyclic at load
	current := from
	for range s.Phases {
		var next pipeline.PhaseType
		for _, phase := range s.Phases {
			if phase.Name == current {
				next = phase.OnPassTo
				break
			}
		}
		if next == "" {
			return false
		}
		if next == to {
			return true
		}
		current = next
	}
	return false
}

// resolveSuites collects each phase's suites in declaration order —
// the order evidence reads and launches happen in — once at load, since
// validateSuiteCoverage has already refused any suite a phase names but the
// spec does not declare
func resolveSuites(phases []phaseSpec, phaseSuiteNames [][]string, suitesByName map[string]suite) []phaseSpec {
	resolved := make([]phaseSpec, 0, len(phases))
	for i, phase := range phases {
		suites := make([]suite, 0, len(phaseSuiteNames[i]))
		for _, suiteName := range phaseSuiteNames[i] {
			suites = append(suites, suitesByName[suiteName])
		}
		phase.Suites = suites
		resolved = append(resolved, phase)
	}
	return resolved
}

// Attrs projects the loaded spec into Starlark as an opaque handle: enough
// to sequence phases by name, nothing that would tempt the engine script
// into re-deriving what the Go layer already resolved
func (s *pipelineSpec) Attrs() scriptrt.StarDict {
	name := ""
	phases := make([]string, 0)
	if s != nil {
		name = s.Name
		for _, phase := range s.Phases {
			phases = append(phases, string(phase.Name))
		}
	}
	return scriptrt.StarDict{
		"name":   scriptrt.MakeStarValue("the spec-declared pipeline identity", name),
		"phases": scriptrt.MakeStarValue("phase names in declaration order", phases),
	}
}
