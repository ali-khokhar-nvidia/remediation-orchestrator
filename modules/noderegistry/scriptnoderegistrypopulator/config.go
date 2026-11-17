// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptnoderegistrypopulator

import "github.com/dsx-ai-factory/remediation-orchestrator/modules"

type ModuleConfig struct{}

func (mc ModuleConfig) Validate() error {
	return nil
}

// ConfigDescriptor returns the scriptnoderegistrypopulator onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Script Node Registry Populator",
		Description: "Populates the node registry from a Starlark script entrypoint; no additional configuration required",
	}
}
