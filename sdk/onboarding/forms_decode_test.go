// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/onboarding/onboardingtest"
)

// A create request carries a module's settings as JSON in module_configs or
// as TOML from the wizard, and both must build the same config. This runs
// over the public forms; the loader tests run it over every form.
func TestJSONAndTOMLInputDecodeAlike(t *testing.T) {
	onboardingtest.CheckFormInputsDecodeAlike(t)
}

// A config that carries its form reaches the wizard only through
// RegisterModuleDescriptor. This runs over the public modules.
func TestDescribedConfigsAreOffered(t *testing.T) {
	onboardingtest.CheckDescribedConfigsAreOffered(t)
}
