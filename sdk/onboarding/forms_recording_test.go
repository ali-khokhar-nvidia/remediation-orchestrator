// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"encoding/json"
	"testing"

	"github.com/sebdah/goldie/v2"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

// TestHandWrittenFormsMatchTheRecording pins every public onboarding form as
// the wizard receives it, so moving a hand-written form from its
// registration onto its config is shown to change nothing. Refresh it with
//
//	bazel run //sdk/onboarding:onboarding_test -- -test.run=TestHandWrittenFormsMatchTheRecording -update
//
// TODO: delete with the ModuleRegistration.ConfigDescriptor field, once every
// hand-written form is a method on its config.
func TestHandWrittenFormsMatchTheRecording(t *testing.T) {
	recording, err := json.MarshalIndent(modules.ListModuleConfigDescriptors(), "", "  ")
	if err != nil {
		t.Fatalf("encode the onboarding forms: %v", err)
	}
	goldie.New(t, goldie.WithNameSuffix(".json")).Assert(t, "onboarding_forms", append(recording, '\n'))
}
