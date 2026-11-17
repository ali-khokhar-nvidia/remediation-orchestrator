// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import "github.com/dsx-ai-factory/remediation-orchestrator/modules"

// ModuleConfig is the per-tenant configuration parsed from the [metrics]
// TOML table. The metrics module is always-loaded by moduleloader regardless
// of whether this table is present, so the struct currently carries no
// fields — its job today is to give the onboarding wizard a stable JSON/TOML
// shape so dependents (e.g. slurm) can declare a dependency on "metrics"
// and have the dep-check find the section in the cumulative TOML.
type ModuleConfig struct{}

// Validate implements modules.ModuleConfig. The empty-table form is valid by
// construction; any future fields would gain real validation here.
func (mc ModuleConfig) Validate() error {
	return nil
}

// ConfigDescriptor returns the metrics onboarding form.
func (ModuleConfig) ConfigDescriptor() modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		DisplayName: "Metrics Module",
		Description: "OpenTelemetry workflow metrics emission. Loaded automatically for every tenant; the table exists so dependents can declare a dependency on it.",
		FieldGroups: nil,
	}
}

// AutoLoad marks metrics as present on every tenant, because dependents load
// it as a hard dependency.
func (ModuleConfig) AutoLoad() bool { return true }

// ProcessRuntime builds metrics into the process-wide runtime as well, so its
// activities register on the process worker.
func (ModuleConfig) ProcessRuntime() bool { return true }
