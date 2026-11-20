// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package orchestration provides shared registration, polling, launch, and run
// persistence for fact-triggered workflows.
// Module is implemented by fact-driven workflow modules. Controller owns the
// shared runtime mechanics and LaunchLifecycle supplies read-only module preparation.
// Fact-driven workflow modules such as breakfix and screentest embed Run in
// their flow context and own admission policy and flow-specific data. They
// implement LaunchLifecycle to read data and build workflow arguments
// without writing to databases or mutating external systems during preparation.
//
// Fact-driven workflow modules inherit Controller's on_fact binding under their
// own Starlark namespace. Ingestion state describes admission;
// an accepted flow's execution and outcome belong to its workflow module.
package orchestration
