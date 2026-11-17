// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package featureflags

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

type ModuleConfig struct {
	UseAmbientFeatureFlags bool `toml:"use_ambient_featureflags" json:"use_ambient_featureflags,omitempty"`
}

func (mc ModuleConfig) Validate() error {
	return nil
}

// ConfigDescriptor returns the featureflags onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Feature Flags Module",
		Description: "Feature flag toggles for runtime behavior",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:       "featureflags-use-ambient-featureflags",
							JSONPath: "use_ambient_featureflags",
							Label:    "Use Ambient Feature Flags",
							Type:     "checkbox",
							HelpText: "Read feature flags from the ambient workflow context instead of querying the store",
						},
					}},
				},
			},
		},
	}
}

// AutoLoad loads featureflags on every tenant, because several modules load it
// as a hard dependency and call it without a nil check.
func (*ModuleConfig) AutoLoad() bool { return true }

func (mc *ModuleConfig) GetUseAmbientFeatureFlags(ctx workflow.Context) (bool, error) {
	var useAmbientFeatureFlags bool
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return mc.UseAmbientFeatureFlags
	})
	err := encoded.Get(&useAmbientFeatureFlags)
	if err != nil {
		return false, fmt.Errorf("failed to get useAmbientFeatureFlags from SideEffect: %w", err)
	}
	return useAmbientFeatureFlags, nil
}
