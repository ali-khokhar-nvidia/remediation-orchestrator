// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestRegisteredPipelinesProvideConsumerMetadata(t *testing.T) {
	seenIDs := make(map[PipelineID]bool)
	for _, registered := range RegisteredPipelines() {
		if registered.ID == "" || registered.Label == "" || registered.Description == "" || registered.Help == "" {
			t.Errorf("registered pipeline has incomplete presentation metadata: %+v", registered)
		}
		// evidence reads select by one tag, so a pipeline holds exactly one
		if len(registered.RunSelectionTags) != 1 {
			t.Errorf("registered pipeline %q selects runs by %v, want exactly one tag", registered.ID, registered.RunSelectionTags)
		}
		if registered.Scope.ScriptName == "" || registered.Scope.EntrypointName == "" {
			t.Errorf("registered pipeline %q has incomplete scope: %+v", registered.ID, registered.Scope)
		}
		if seenIDs[registered.ID] {
			t.Errorf("registered pipeline ID %q is duplicated", registered.ID)
		}
		seenIDs[registered.ID] = true
	}
}

// the spec-driven pipeline owns its own scope, run selection and phases, so
// operator state and resets for it never touch the live pipeline's
func TestTouchlessSpecPipelineIsRegistered(t *testing.T) {
	id, ok := PipelineIDForScope(TouchlessPipelineSpecScope())
	if !ok || id != PipelineTouchlessSpecTesting {
		t.Fatalf("spec scope maps to (%q, %v), want %q", id, ok, PipelineTouchlessSpecTesting)
	}
	for _, registered := range RegisteredPipelines() {
		if registered.ID == PipelineTouchlessSpecTesting &&
			!slices.Equal(registered.RunSelectionTags, []string{E2ETouchlessSpecPipelineTag}) {
			t.Errorf("spec pipeline selects runs by %v, want its own tag alone", registered.RunSelectionTags)
		}
	}
	for _, phase := range []PhaseType{PhaseSNST, PhaseMNST, PhaseMRST, PhaseWLST} {
		if err := ValidatePhaseForScope(TouchlessPipelineSpecScope(), phase); err != nil {
			t.Errorf("phase %s under the spec scope: %v", phase, err)
		}
	}
}

// The synthetic fixture keeps the workflow-facing entrypoint contract independent
// of the Go catalog so a catalog rename requires an explicit compatibility update.
func TestTouchlessPipelineCatalogMatchesContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("testdata", "workflow_catalog_contract.star"))
	if err != nil {
		t.Fatalf("read workflow catalog contract fixture: %v", err)
	}
	fixture := string(contents)

	entrypointDef := "def " + TouchlessPipelineEntrypointName + "("
	if !strings.Contains(fixture, entrypointDef) {
		t.Fatalf("contract fixture missing registered entrypoint definition %q", entrypointDef)
	}

	registerCall := "register_workflow(" + TouchlessPipelineEntrypointName + ")"
	if !strings.Contains(fixture, registerCall) {
		t.Fatalf("contract fixture missing registered workflow call %q", registerCall)
	}
}
