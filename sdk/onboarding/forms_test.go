// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboarding

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/onboarding/onboardingtest"
)

func TestCheckFormsAcceptsTheRegisteredForms(t *testing.T) {
	onboardingtest.CheckForms(t)
}

func TestFormModulesSurviveTheEditPath(t *testing.T) {
	onboardingtest.CheckFormsSurviveTheEditPath(t)
}
