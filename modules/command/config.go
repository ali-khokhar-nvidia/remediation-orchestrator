// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"fmt"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

type ModuleConfig struct {
	DefaultTimeout  string `toml:"default_timeout" json:"default_timeout,omitempty"`
	ExecutionMethod string `toml:"execution_method" json:"execution_method,omitempty"`
}

func (mc ModuleConfig) Validate() error {
	if mc.DefaultTimeout == "" {
		return fmt.Errorf("default_timeout is required")
	}

	timeoutDuration, err := time.ParseDuration(mc.DefaultTimeout)
	if err != nil {
		return fmt.Errorf("invalid timeout format: %w", err)
	}

	if timeoutDuration < 1*time.Second {
		return fmt.Errorf("default_timeout must be at least 1 second")
	}

	if mc.ExecutionMethod != "ssh" {
		return fmt.Errorf("the only supported execution method is 'ssh'")
	}
	return nil
}

// ConfigDescriptor returns the command onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Command Module",
		Description: "Settings for executing shell commands on remote nodes",
		FieldGroups: []modules.FormFieldGroup{
			{
				Rows: []modules.FormRow{
					{Fields: []modules.FormField{
						{
							ID:          "command-default-timeout",
							JSONPath:    "default_timeout",
							Label:       "Default Timeout",
							Type:        "duration",
							Placeholder: "e.g. 30s",
							HelpText:    "Default timeout for a single command (Go duration, must be >= 1s)",
							Required:    true,
						},
						{
							ID:          "command-execution-method",
							JSONPath:    "execution_method",
							Label:       "Execution Method",
							Type:        "text",
							Placeholder: "ssh",
							HelpText:    "Transport used to run commands; only 'ssh' is supported",
							Required:    true,
						},
					}},
				},
			},
		},
	}
}
