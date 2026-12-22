// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

// ModuleConfig has no settings. ScriptRT supplies the caller's logger.
type ModuleConfig struct{}

// Validate accepts the empty configuration.
func (ModuleConfig) Validate() error { return nil }

// AutoLoad makes logging available to every tenant without a configuration table.
func (ModuleConfig) AutoLoad() bool { return true }

// ProcessRuntime makes logging available while scripts are compiled before tenant selection.
func (ModuleConfig) ProcessRuntime() bool { return true }
